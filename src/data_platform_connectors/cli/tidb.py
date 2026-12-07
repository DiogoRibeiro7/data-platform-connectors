"""``data-platform-lab tidb``: TiDB Cloud Starter checks, probes, publication and quota.

Every command prints one JSON document and never a host, user prefix, password or
connection string. Exit codes: 0 success, 2 configuration, 3 database, 4 rejected
(verification failure, quota gate or unsafe request).

Identities: ``check``/``connect`` take ``--role``; ``capabilities``, ``verify`` and ``quota``
read as the reader; ``publish --apply`` and ``tiflash --apply`` write as the writer and verify
as the reader; ``identities`` is the only command that uses the administrator, and it
refuses to run in GitHub Actions.
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Mapping
from pathlib import Path
from typing import NoReturn

from data_platform_core.config.environment import default_root, find_environment_root
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.providers import Action, gate

from data_platform_connectors.cli.support import (
    EXIT_CONFIGURATION,
    EXIT_DATABASE,
    EXIT_REJECTED,
    Rejected,
    in_github_actions,
    is_large,
    pinned_source,
)
from data_platform_connectors.cli.support import add_pin_arguments as _pins
from data_platform_connectors.cli.support import emit as _emit
from data_platform_connectors.providers.registry import assess
from data_platform_connectors.relational.mysql.client import (
    MySQLClient,
    MySQLError,
    pymysql_connector,
    quote_identifier,
)
from data_platform_connectors.relational.mysql.publication import (
    MySQLSink,
    MySQLVerifier,
    PublicationError,
    PublicationPlan,
    publish,
    verify,
)
from data_platform_connectors.relational.tidb import capabilities, identities, quota
from data_platform_connectors.relational.tidb.settings import PROVIDER_ID, TidbRole, resolve_tidb

__all__ = ["EXIT_CONFIGURATION", "EXIT_DATABASE", "EXIT_REJECTED", "main"]


def _in_ci(environ: Mapping[str, str] | None) -> bool:
    return in_github_actions(environ)


def _client(
    role: TidbRole,
    environ: Mapping[str, str] | None,
    root: Path | None,
    *,
    use_database: bool = True,
) -> MySQLClient:
    if role is TidbRole.ADMIN and _in_ci(environ):
        raise Rejected("The administrator identity is never used in GitHub Actions.")
    settings = resolve_tidb(role, environ=environ, root=root)
    connector = pymysql_connector(settings, use_database=use_database)
    return MySQLClient(connector, read_only=role is TidbRole.READER)


_source = pinned_source


def _quota_gate(reader: MySQLClient, *, essential: bool, large: bool) -> dict[str, object]:
    assessments = [
        item for item in assess(quota.measure(reader)) if item.provider_id == PROVIDER_ID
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


def _connect_report(client: MySQLClient, role: TidbRole, database: str) -> dict[str, object]:
    started = time.perf_counter()
    client.query("SELECT 1")
    latency = (time.perf_counter() - started) * 1000
    status = dict(
        (str(name), str(value))
        for name, value in client.query(
            "SHOW STATUS WHERE Variable_name IN ('Ssl_version', 'Ssl_cipher')"
        )
    )
    grants = [str(row[0]) for row in client.query("SHOW GRANTS")]
    return {
        "status": "connected",
        "role": role.value,
        "server_version": client.server_version(),
        "tls_version": status.get("Ssl_version") or None,
        "tls_cipher": bool(status.get("Ssl_cipher")),
        "database": database,
        "privileges": sorted(identities.granted_privileges(grants, database)),
        "round_trip_ms": round(latency, 1),
    }


def main(argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="data-platform-lab tidb", allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    roles = [item.value for item in TidbRole]

    check = commands.add_parser("check", help="Validate settings for one role; no connection.")
    check.add_argument("--role", choices=roles, required=True)
    connect = commands.add_parser("connect", help="Connect over TLS and report value-free facts.")
    connect.add_argument("--role", choices=roles, required=True)

    ident = commands.add_parser("identities", help="Create the database, writer and reader.")
    ident.add_argument("--apply", action="store_true")
    ident.add_argument("--rotate", action="append", choices=["writer", "reader"], default=[])

    probes = commands.add_parser("capabilities", help="Documented versus verified capabilities.")
    probes.add_argument("--writer", action="store_true", help="Also run probes that write.")
    probes.add_argument("--tiflash", action="store_true", help="Also probe TiFlash and indexes.")
    probes.add_argument("--wait-seconds", type=float, default=300.0)
    probes.add_argument("--output", type=Path)

    pub = commands.add_parser("publish", help="Preview or publish one pinned Parquet table.")
    _pins(pub)
    pub.add_argument("--apply", action="store_true")
    pub.add_argument("--essential", action="store_true")
    pub.add_argument("--batch-size", type=int, default=1_000)
    pub.add_argument("--receipt", type=Path)

    ver = commands.add_parser("verify", help="Re-verify an accepted table as the reader.")
    _pins(ver)
    ver.add_argument("--output", type=Path)

    flash = commands.add_parser("tiflash", help="TiFlash pilot on an accepted table.")
    _pins(flash)
    flash.add_argument("--apply", action="store_true", help="Request the replica (writer).")
    flash.add_argument("--wait-seconds", type=float, default=600.0)
    flash.add_argument("--output", type=Path)

    usage = commands.add_parser("quota", help="Measure what SQL exposes and assess it.")
    usage.add_argument("--role", choices=["reader", "writer"], default="reader")
    usage.add_argument("--output", type=Path)
    args = parser.parse_args(argv)

    root = default_root(environ)
    if args.command == "identities" and root is None:
        root = find_environment_root(environ=environ)
    clients: list[MySQLClient] = []

    def open_client(role: TidbRole, *, use_database: bool = True) -> MySQLClient:
        client = _client(role, environ, root, use_database=use_database)
        clients.append(client)
        return client

    def fail(code: int, payload: Mapping[str, object]) -> NoReturn:
        print(json.dumps({"status": "failed", **payload}, sort_keys=True))
        raise SystemExit(code)

    try:
        if args.command == "check":
            settings = resolve_tidb(TidbRole(args.role), environ=environ, root=root)
            _emit({"status": "valid", **settings.describe()})
        elif args.command == "connect":
            role = TidbRole(args.role)
            settings = resolve_tidb(role, environ=environ, root=root)
            client = open_client(role, use_database=role is not TidbRole.ADMIN)
            _emit(_connect_report(client, role, settings.database))
        elif args.command == "identities":
            if _in_ci(environ) or root is None:
                raise Rejected("Identities are provisioned locally, from the repository root.")
            settings = resolve_tidb(TidbRole.ADMIN, environ=environ, root=root)
            admin = open_client(TidbRole.ADMIN, use_database=False)
            outcomes = identities.provision(
                admin,
                settings,
                root / ".env.tidb",
                apply=args.apply,
                rotate=frozenset(TidbRole(item) for item in args.rotate),
            )
            result: dict[str, object] = {
                "status": "applied" if args.apply else "planned",
                "database": settings.database,
                "identities": [item.describe() for item in outcomes],
            }
            if args.apply:
                result["verification"] = {
                    role.value: _connect_report(open_client(role), role, settings.database)
                    for role in (TidbRole.WRITER, TidbRole.READER)
                }
            _emit(result)
        elif args.command == "capabilities":
            reader = open_client(TidbRole.READER)
            writer = open_client(TidbRole.WRITER) if args.writer else None
            report = capabilities.discover(
                reader, writer, tiflash=args.tiflash, wait_seconds=args.wait_seconds
            ).describe()
            _emit(report, args.output)
        elif args.command == "publish":
            source, size = _source(args, environ, root)
            plan = PublicationPlan.build(source)
            if not args.apply:
                _emit({"status": "preview", "plan": plan.describe()})
                return
            large = is_large(source, size)
            reader = open_client(TidbRole.READER)
            writer = open_client(TidbRole.WRITER)
            quota_report = _quota_gate(reader, essential=args.essential, large=large)
            receipt = publish(
                plan, MySQLSink(writer), MySQLVerifier(reader), batch_size=args.batch_size
            )
            _emit(
                {
                    **receipt.describe(),
                    "provider": PROVIDER_ID,
                    "server_version": reader.server_version(),
                    "quota_gate": quota_report,
                },
                args.receipt,
            )
        elif args.command == "verify":
            source, _ = _source(args, environ, root)
            plan = PublicationPlan.build(source)
            reader = open_client(TidbRole.READER)
            verifier = MySQLVerifier(reader)
            entry = verifier.accepted(source.dataset_id, source.parquet_sha256)
            if entry is None:
                raise Rejected("No accepted publication exists for these pins.")
            if entry.content_sha256 != plan.content_sha256:
                raise Rejected("The ledger records different content for these pins.")
            gates = verify(plan, verifier, entry.table)
            _emit(
                {
                    "status": "verified",
                    "dataset_id": source.dataset_id,
                    "table": entry.table,
                    "rows": len(source.rows),
                    "content_sha256": plan.content_sha256,
                    "accepted_at": entry.accepted_at,
                    "gates": gates,
                },
                args.output,
            )
        elif args.command == "tiflash":
            source, _ = _source(args, environ, root)
            plan = PublicationPlan.build(source)
            reader = open_client(TidbRole.READER)
            entry = MySQLVerifier(reader).accepted(source.dataset_id, source.parquet_sha256)
            if entry is None:
                raise Rejected("Publish and accept the table before the TiFlash pilot.")
            if args.apply:
                capabilities.set_tiflash_replica(open_client(TidbRole.WRITER), entry.table)
            _emit(_tiflash_pilot(reader, plan, entry.table, args.wait_seconds), args.output)
        else:
            client = open_client(TidbRole(args.role))
            measurements = quota.measure(client)
            assessments = [
                item.describe() for item in assess(measurements) if item.provider_id == PROVIDER_ID
            ]
            _emit({"provider": PROVIDER_ID, "assessments": assessments}, args.output)
    except ConfigurationError as error:
        fail(EXIT_CONFIGURATION, error.describe())
    except MySQLError as error:
        fail(EXIT_DATABASE, {"error": str(error), "code": error.code})
    except (Rejected, PublicationError) as error:
        fail(EXIT_REJECTED, {"error": str(error)})
    except identities.ProvisioningError as error:
        fail(EXIT_REJECTED, {"error": str(error)})
    finally:
        for client in clients:
            client.close()


def _tiflash_pilot(
    reader: MySQLClient, plan: PublicationPlan, table: str, wait_seconds: float
) -> dict[str, object]:
    """Compare a grouped aggregate on TiKV (row) and TiFlash (columnar) storage."""
    if not capabilities.tiflash_available(reader, table, wait_seconds):
        raise Rejected(f"No available TiFlash replica on {table} within {wait_seconds:.0f} s.")
    group = plan.source.keys[0]
    numeric = [
        (0 if kind.upper() == "DOUBLE" else 1, name)
        for name, kind in plan.source.columns
        if kind.upper() in {"DOUBLE", "INTEGER", "BIGINT"} and name not in plan.source.keys
    ]
    measure = min(numeric)[1] if numeric else None
    if measure is None:
        raise Rejected("The table has no numeric column to aggregate.")
    quoted = quote_identifier(table)
    results: dict[str, object] = {}
    answers: dict[str, list[tuple[str, ...]]] = {}
    for engine in ("tikv", "tiflash"):
        sql = (
            f"SELECT /*+ READ_FROM_STORAGE({engine.upper()}[{table}]) */ "
            f"{quote_identifier(group)}, COUNT(*), SUM({quote_identifier(measure)}) "
            f"FROM {quoted} GROUP BY {quote_identifier(group)} ORDER BY {quote_identifier(group)}"
        )
        plan_text = capabilities.explain(reader, sql).lower()
        started = time.perf_counter()
        rows = reader.query(sql)
        elapsed = (time.perf_counter() - started) * 1000
        answers[engine] = [tuple(str(cell) for cell in row[:2]) for row in rows]
        results[engine] = {
            "uses_engine": engine in plan_text,
            "mpp": "mpp" in plan_text or "exchangesender" in plan_text,
            "groups": len(rows),
            "elapsed_ms": round(elapsed, 1),
        }
    if answers["tikv"] != answers["tiflash"]:
        raise Rejected("TiKV and TiFlash returned different group counts.")
    return {
        "status": "verified",
        "table": table,
        "aggregate": f"COUNT(*), SUM({measure}) GROUP BY {group}",
        "engines": results,
        "results_match": True,
    }
