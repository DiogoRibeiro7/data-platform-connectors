"""``data-platform-lab mongodb``: Atlas checks, probes, publication, reconciliation and quota.

Every command prints one JSON document and never a host, user, password or connection
string. Exit codes: 0 success, 2 configuration, 3 database or Atlas API, 4 rejected
(verification failure, tier or quota gate, unsafe request).

Hosted writes (``capabilities`` and ``publish --apply``) first confirm through the Atlas
Administration API that the configured host is the expected cluster on the Free (M0) tier;
without that evidence they are refused. ``check``, ``connect``, ``inspect``, ``quota`` and
``reconcile`` only read.
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any, NoReturn

from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.providers import Action, gate
from data_platform_core.tables import PublicationError

from data_platform_connectors.cli.support import (
    EXIT_CONFIGURATION,
    EXIT_DATABASE,
    EXIT_REJECTED,
    Rejected,
    add_pin_arguments,
    emit,
    is_large,
    pinned_source,
)
from data_platform_connectors.document.mongodb import capabilities, quota
from data_platform_connectors.document.mongodb.atlas import (
    MAX_MINUTES,
    AtlasApi,
    AtlasApiError,
    TierRejected,
    Transport,
    require_free_tier,
    runner_address,
    urllib_transport,
)
from data_platform_connectors.document.mongodb.settings import (
    MongoSettings,
    resolve_atlas_api,
    resolve_mongodb,
)
from data_platform_connectors.document.mongodb.store import MongoDocumentStore, MongoStoreError
from data_platform_connectors.document.publication import DocumentPlan, publish, verify
from data_platform_connectors.providers.registry import assess

__all__ = ["EXIT_CONFIGURATION", "EXIT_DATABASE", "EXIT_REJECTED", "main"]


def _provider_id(settings: MongoSettings) -> str:
    return str(settings.describe()["provider"])


def _connect_report(store: MongoDocumentStore) -> dict[str, object]:
    started = time.perf_counter()
    store.ping()
    latency = (time.perf_counter() - started) * 1000
    settings = store.settings
    return {
        "status": "connected",
        **settings.describe(),
        "server": store.server_info(),
        "roles": store.roles(),
        "round_trip_ms": round(latency, 1),
    }


def _quota_gate(
    store: MongoDocumentStore, provider_id: str, *, essential: bool, large: bool
) -> dict[str, object]:
    assessments = [
        item
        for item in assess(quota.measure(store, provider_id=provider_id))
        if item.provider_id == provider_id
    ]
    action = gate(assessments, essential=essential, large=large)
    report: dict[str, object] = {
        "action": action.value,
        "essential": essential,
        "large": large,
        "assessments": [item.describe() for item in assessments],
    }
    if action is not Action.OK:
        raise Rejected(f"Quota gate refused the publication ({action.value}).")
    return report


def _quota_report(store: MongoDocumentStore, provider_id: str) -> dict[str, object]:
    if provider_id != "mongodb-atlas":
        return {"provider": provider_id, "assessments": [], "note": "local deployment"}
    assessments = [
        item.describe()
        for item in assess(quota.measure(store, provider_id=provider_id))
        if item.provider_id == provider_id
    ]
    return {"provider": provider_id, "assessments": assessments}


def main(
    argv: list[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    driver: Any | None = None,
    transport: Transport = urllib_transport,
) -> None:
    parser = argparse.ArgumentParser(prog="data-platform-lab mongodb", allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="Validate settings; no connection.")
    commands.add_parser("connect", help="Connect and report value-free facts.")
    commands.add_parser("tier", help="Read the cluster tier through the Atlas API.")

    access = commands.add_parser("access", help="Temporary network access for one address.")
    access.add_argument("action", choices=("grant", "revoke"))
    access.add_argument("--ip", required=True, help="One public IP address (no CIDR).")
    access.add_argument("--minutes", type=int, default=60)

    probes = commands.add_parser("capabilities", help="Documented versus verified capabilities.")
    probes.add_argument("--search", action="store_true", help="Also probe Atlas Search.")
    probes.add_argument("--wait-seconds", type=float, default=300.0)
    probes.add_argument("--output", type=Path)

    look = commands.add_parser("inspect", help="Collections, sizes, indexes and publications.")
    look.add_argument("--output", type=Path)

    usage = commands.add_parser("quota", help="Measure what a login can observe and assess it.")
    usage.add_argument("--output", type=Path)

    pub = commands.add_parser("publish", help="Preview or publish one pinned Parquet table.")
    add_pin_arguments(pub)
    pub.add_argument("--apply", action="store_true")
    pub.add_argument("--essential", action="store_true")
    pub.add_argument("--batch-size", type=int, default=500)
    pub.add_argument("--receipt", type=Path)

    rec = commands.add_parser("reconcile", help="Re-verify an accepted publication (read-only).")
    add_pin_arguments(rec)
    rec.add_argument("--output", type=Path)
    args = parser.parse_args(argv)

    root = default_root(environ)
    stores: list[MongoDocumentStore] = []

    def settings() -> MongoSettings:
        return resolve_mongodb(environ=environ, root=root)

    def open_store(resolved: MongoSettings) -> MongoDocumentStore:
        store = MongoDocumentStore(resolved, driver=driver)
        stores.append(store)
        return store

    def atlas_api() -> AtlasApi:
        api_settings = resolve_atlas_api(environ=environ, root=root)
        if api_settings is None:
            raise Rejected(
                "The Atlas Administration API is not configured: set MONGODB_ATLAS_PROJECT_ID, "
                "MONGODB_ATLAS_CLIENT_ID and MONGODB_ATLAS_CLIENT_SECRET."
            )
        return AtlasApi(api_settings, transport=transport)

    def tier_gate(resolved: MongoSettings) -> dict[str, object]:
        if resolved.deployment == "local":
            return {"deployment": "local", "evidence": "loopback host"}
        try:
            api = atlas_api()
        except Rejected:
            raise Rejected(
                "Hosted writes need the cluster tier verified through the Atlas "
                "Administration API (MONGODB_ATLAS_PROJECT_ID, MONGODB_ATLAS_CLIENT_ID, "
                "MONGODB_ATLAS_CLIENT_SECRET)."
            ) from None
        return require_free_tier(api.cluster(), resolved)

    def fail(code: int, payload: Mapping[str, object]) -> NoReturn:
        print(json.dumps({"status": "failed", **payload}, sort_keys=True))
        raise SystemExit(code)

    try:
        if args.command == "check":
            resolved = settings()
            api_settings = resolve_atlas_api(environ=environ, root=root)
            emit(
                {
                    "status": "valid",
                    **resolved.describe(),
                    "atlas_api": None if api_settings is None else api_settings.describe(),
                }
            )
        elif args.command == "connect":
            emit(_connect_report(open_store(settings())))
        elif args.command == "tier":
            resolved = settings()
            if resolved.deployment != "atlas":
                raise Rejected("The configured deployment is local; there is no Atlas tier.")
            api = atlas_api()
            cluster = api.cluster()
            emit(
                {
                    "status": "read",
                    **cluster.describe(),
                    "host_matches": cluster.srv_host == resolved.host,
                    "network_access": api.access_summary(),
                }
            )
        elif args.command == "access":
            try:
                address = runner_address(args.ip)
            except ValueError as error:
                raise ConfigurationError(str(error), invalid=("--ip",)) from None
            if not 5 <= args.minutes <= MAX_MINUTES:
                raise ConfigurationError(
                    f"--minutes must be from 5 to {MAX_MINUTES}.", invalid=("--minutes",)
                )
            api = atlas_api()
            if args.action == "grant":
                expires = api.grant(address, args.minutes)
                emit({"status": "granted", "address": "***", "expires_at": expires})
            else:
                removed = api.revoke(address)
                emit({"status": "revoked" if removed else "absent", "address": "***"})
        elif args.command == "capabilities":
            resolved = settings()
            tier_evidence = tier_gate(resolved)
            store = open_store(resolved)
            report = capabilities.discover(
                store,
                provider_id=_provider_id(resolved),
                search=args.search,
                wait_seconds=args.wait_seconds,
            ).describe()
            emit({**report, "tier": tier_evidence}, args.output)
        elif args.command == "inspect":
            store = open_store(settings())
            emit(
                {
                    "status": "inspected",
                    "database": store.settings.database,
                    "collections": store.inspect(),
                    "publications": store.ledger()
                    if "dpl_publications" in store.collection_names()
                    else [],
                },
                args.output,
            )
        elif args.command == "quota":
            resolved = settings()
            emit(_quota_report(open_store(resolved), _provider_id(resolved)), args.output)
        elif args.command == "publish":
            source, size = pinned_source(args, environ, root)
            plan = DocumentPlan.build(source)
            if not args.apply:
                emit({"status": "preview", "plan": plan.describe()})
                return
            resolved = settings()
            tier_evidence = tier_gate(resolved)
            writer = open_store(resolved)
            reader = open_store(resolved)  # a separate client verifies the writes
            provider_id = _provider_id(resolved)
            quota_report = _quota_gate(
                reader, provider_id, essential=args.essential, large=is_large(source, size)
            )
            receipt = publish(plan, writer, reader, batch_size=args.batch_size)
            emit(
                {
                    **receipt.describe(),
                    "provider": provider_id,
                    "server": reader.server_info(),
                    "tier": tier_evidence,
                    "quota_gate": quota_report,
                },
                args.receipt,
            )
        else:
            source, _ = pinned_source(args, environ, root)
            plan = DocumentPlan.build(source)
            store = open_store(settings())
            entry = store.ledger_get(plan.ledger_id)
            if entry is None:
                raise Rejected("No accepted publication exists for these pins.")
            if (
                entry.get("content_sha256") != plan.content_sha256
                or entry.get("collection") != plan.collection
            ):
                raise Rejected("The ledger records different content for these pins.")
            gates = verify(plan, store)
            emit(
                {
                    "status": "reconciled",
                    "dataset_id": source.dataset_id,
                    "collection": plan.collection,
                    "documents": len(plan.documents),
                    "content_sha256": plan.content_sha256,
                    "accepted_at": entry.get("accepted_at"),
                    "gates": gates,
                },
                args.output,
            )
    except ConfigurationError as error:
        fail(EXIT_CONFIGURATION, error.describe())
    except MongoStoreError as error:
        fail(EXIT_DATABASE, {"error": str(error), "code": error.code})
    except AtlasApiError as error:
        fail(EXIT_DATABASE, {"error": str(error), "http_status": error.status})
    except (Rejected, TierRejected, PublicationError) as error:
        fail(EXIT_REJECTED, {"error": str(error)})
    finally:
        for store in stores:
            store.close()
