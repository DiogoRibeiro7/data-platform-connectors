"""``data-platform-lab gcp``, ``bigquery`` and ``firestore``: checks, health, probes, queries.

Every command prints one JSON document and never an access token or credential file. ``gcp
check`` reads no credentials and contacts nothing. Every other command loads Application
Default Credentials, reads the project's actual billing state and applies the billing
policy before it touches BigQuery or Firestore. Exit codes: 0 success, 2 configuration,
3 Google Cloud API, 4 refused by policy.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from data_platform_core.config.environment import default_root
from data_platform_core.config.providers import Action, Measurement, gate

from data_platform_connectors.cli.google_runtime import Hooks, Session, run
from data_platform_connectors.cli.support import (
    EXIT_REJECTED,
    Rejected,
    add_pin_arguments,
    emit,
    is_large,
    pinned_source,
)
from data_platform_connectors.document.publication import DocumentPlan
from data_platform_connectors.document.publication import publish as publish_documents
from data_platform_connectors.document.publication import verify as verify_documents
from data_platform_connectors.google import capabilities, quota
from data_platform_connectors.google import publication as bq_publication
from data_platform_connectors.google.bigquery import MAX_ROWS
from data_platform_connectors.google.firestore import (
    MAX_BATCH,
    MAX_READ,
    OPERATORS,
    estimated_storage,
)
from data_platform_connectors.google.project import read_project
from data_platform_connectors.google.settings import (
    credential_like_names,
    resolve_bigquery,
    resolve_federation,
    resolve_firestore,
    resolve_inactive,
    resolve_project,
)
from data_platform_connectors.providers.registry import assess

SERVICES = ("bigquery", "firestore")


def _parameters(raw: str | None) -> list[object] | dict[str, object] | None:
    """``--params``: a JSON array (positional ``?``) or object (named ``@name``) of scalars."""
    if raw is None:
        return None
    value = json.loads(raw)
    items = value.values() if isinstance(value, dict) else value
    if not isinstance(value, list | dict) or any(
        isinstance(item, list | dict) or item is None for item in items
    ):
        raise ValueError("--params must be a JSON array or object of non-null scalars.")
    return value


def _jsonable_row(row: tuple[object, ...]) -> list[object]:
    return [item if isinstance(item, str | int | float | bool) else str(item) for item in row]


Now = Callable[[], datetime]


def _utc_now() -> datetime:
    return datetime.now(UTC)


def quota_gate(
    measurements: list[Measurement],
    provider: str,
    *,
    essential: bool,
    large: bool,
    required: tuple[str, ...],
) -> dict[str, object]:
    """The shared threshold gate, failing closed when a required figure is unknown."""
    assessments = [item for item in assess(measurements) if item.provider_id == provider]
    report: dict[str, object] = {
        "essential": essential,
        "large": large,
        "assessments": [item.describe() for item in assessments],
    }
    unknown = [
        item.quota.metric
        for item in assessments
        if item.quota.metric in required and item.ratio is None
    ]
    if unknown:
        raise Rejected(
            f"Quota gate: {', '.join(unknown)} could not be measured; hosted publication "
            "fails closed until it can be."
        )
    action = gate(assessments, essential=essential, large=large)
    report["action"] = action.value
    if action is not Action.OK:
        raise Rejected(f"Quota gate refused the publication ({action.value}).")
    return report


def _add_publish_arguments(parser: argparse.ArgumentParser) -> None:
    add_pin_arguments(parser)
    parser.add_argument(
        "--apply", action="store_true", help="Write. Without it, print the plan (no credentials)."
    )
    parser.add_argument(
        "--essential", action="store_true", help="Allowed at 95%% of a quota (still not above)."
    )
    parser.add_argument("--receipt", type=Path)


def gcp_main(
    argv: list[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    hooks: Hooks | None = None,
    now: Now = _utc_now,
) -> None:
    """``gcp check | auth | health | capabilities | quota``."""
    parser = argparse.ArgumentParser(prog="data-platform-lab gcp", allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="Validate settings; no credentials, no network.")
    commands.add_parser("auth", help="Load ADC, refresh it, and read project and billing.")
    health = commands.add_parser("health", help="Read-only health of BigQuery and Firestore.")
    health.add_argument("--service", choices=(*SERVICES, "all"), default="all")
    health.add_argument("--output", type=Path)
    probes = commands.add_parser("capabilities", help="Documented versus verified capabilities.")
    probes.add_argument("--service", choices=(*SERVICES, "all"), default="all")
    probes.add_argument(
        "--write-probes",
        action="store_true",
        help="Also write, page, transact and delete three Firestore probe documents.",
    )
    probes.add_argument("--output", type=Path)
    usage = commands.add_parser("quota", help="Free-tier consumption with its basis.")
    usage.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    root = default_root(environ)
    active = hooks or Hooks()
    sessions: list[Session] = []

    def open_session() -> Session:
        session = Session(resolve_project(environ=environ, root=root), active)
        sessions.append(session)
        return session

    def body() -> None:
        if args.command == "check":
            project = resolve_project(environ=environ, root=root)
            report: dict[str, object] = {"status": "valid", **project.describe()}
            report["federation"] = resolve_federation(environ=environ, root=root).describe()
            report["bigquery"] = resolve_bigquery(environ=environ, root=root).describe()
            report["firestore"] = resolve_firestore(environ=environ, root=root).describe()
            report["inactive"] = resolve_inactive(environ=environ, root=root).describe()
            flagged = credential_like_names(root)
            report["credential_like_names_in_env_file"] = flagged
            if flagged:
                report["status"] = "policy-violation"
            emit(report)
            if flagged:
                raise SystemExit(EXIT_REJECTED)  # Names only were reported, never values.
            return
        session = open_session()
        authenticated = session.verify()
        identity = read_project(session.transport, session.project)
        billing, warnings = session.billing(write=False)
        report = {
            **session.project.describe(),
            "authentication": authenticated,
            **identity,
            **billing.describe(),
            "warnings": warnings,
        }
        if args.command == "auth":
            emit({"status": "authenticated", **report})
            return
        if args.command == "quota":
            moment = now()
            adapter = session.bigquery(resolve_bigquery(environ=environ, root=root))
            store_settings = resolve_firestore(environ=environ, root=root)
            measured, observed = quota.bigquery_measurements(adapter, now=moment)
            firestore_measured, firestore_observed = quota.firestore_measurements(
                session.transport,
                store_settings,
                now=moment,
                store=session.firestore(store_settings),
            )
            assessments = [
                item.describe()
                for item in assess([*measured, *firestore_measured])
                if item.provider_id in {"bigquery", "firestore"}
            ]
            emit(
                {
                    "status": "measured",
                    **report,
                    "assessments": assessments,
                    "observations": {"bigquery": observed, "firestore": firestore_observed},
                    "unknown_is_never_zero": True,
                },
                args.output,
            )
            return
        services = SERVICES if args.service == "all" else (args.service,)
        if args.command == "health":
            if "bigquery" in services:
                adapter = session.bigquery(resolve_bigquery(environ=environ, root=root))
                report["bigquery"] = {**adapter.health(), "dataset": adapter.dataset()}
            if "firestore" in services:
                store = session.firestore(resolve_firestore(environ=environ, root=root))
                report["firestore"] = {**store.health(), "database": store.database()}
            emit({"status": "healthy", **report}, args.output)
            return
        results: list[capabilities.ProbeResult] = []
        if "bigquery" in services:
            adapter = session.bigquery(resolve_bigquery(environ=environ, root=root))
            results.extend(capabilities.bigquery_probes(adapter))
        if "firestore" in services:
            if args.write_probes:
                session.billing(write=True)  # Writes fail closed unless billing is readable.
            store = session.firestore(resolve_firestore(environ=environ, root=root))
            results.extend(capabilities.firestore_probes(store, write_probes=args.write_probes))
        described = capabilities.CapabilityReport(tuple(results)).describe()
        emit({**report, **described}, args.output)
        if described["status"] == "failed":
            raise SystemExit(EXIT_REJECTED)

    run(body, sessions)


def bigquery_main(
    argv: list[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    hooks: Hooks | None = None,
    now: Now = _utc_now,
) -> None:
    """``bigquery inspect | query-plan | query | publish | verify | publications``."""
    parser = argparse.ArgumentParser(prog="data-platform-lab bigquery", allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    look = commands.add_parser("inspect", help="Dataset metadata, tables and schemas.")
    look.add_argument("--schemas", action="store_true", help="Include each table's columns.")
    look.add_argument("--output", type=Path)
    plan = commands.add_parser("query-plan", help="Dry run: statement type and byte estimate.")
    plan.add_argument("--sql", required=True)
    plan.add_argument("--params", help="JSON array (?) or object (@name) of scalar values.")
    query = commands.add_parser("query", help="Run one read-only SELECT under the byte ceiling.")
    query.add_argument("--sql", required=True)
    query.add_argument("--params", help="JSON array (?) or object (@name) of scalar values.")
    query.add_argument("--max-rows", type=int, default=100)
    query.add_argument("--output", type=Path)
    pub = commands.add_parser(
        "publish", help="Plan, or with --apply load, verify and accept, one pinned table."
    )
    _add_publish_arguments(pub)
    check = commands.add_parser("verify", help="Re-verify an accepted publication (read-only).")
    add_pin_arguments(check)
    check.add_argument("--output", type=Path)
    listed = commands.add_parser(
        "publications", help="Accepted publications and whether each table still exists."
    )
    listed.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    root = default_root(environ)
    active = hooks or Hooks()
    sessions: list[Session] = []

    def body() -> None:
        settings = resolve_bigquery(environ=environ, root=root)
        if args.command == "publish" and not args.apply:
            source, size = pinned_source(args, environ, root)
            plan = bq_publication.TablePlan.build(source, settings)
            emit(
                {
                    "status": "planned",
                    **plan.describe(),
                    "large": is_large(source, size),
                    "next": "add --apply to load, verify and accept (needs credentials)",
                },
                args.receipt,
            )
            return
        session = Session(settings.project, active)
        sessions.append(session)
        billing, warnings = session.billing(write=args.command == "publish")
        adapter = session.bigquery(settings)
        context: dict[str, object] = {
            "project": settings.project.project_id,
            "dataset": settings.dataset,
            "location": settings.location,
            "mode": settings.mode,
            **billing.describe(),
            "warnings": warnings,
        }
        if args.command == "inspect":
            tables = adapter.tables()
            if args.schemas:
                for item in tables:
                    item["columns"] = [
                        {"name": name, "type": kind, "mode": mode}
                        for name, kind, mode in adapter.schema(str(item["table"]))
                    ]
            emit(
                {"status": "inspected", **context, **adapter.dataset(), "tables": tables},
                args.output,
            )
        elif args.command == "query-plan":
            found = adapter.dry_run(args.sql, _parameters(args.params))
            emit({"status": "planned", **context, "plan": found.describe()})
        elif args.command == "publish":
            source, size = pinned_source(args, environ, root)
            plan = bq_publication.TablePlan.build(source, settings)
            ledger_settings = resolve_firestore(environ=environ, root=root)
            measured, _ = quota.bigquery_measurements(adapter, now=now())
            measured = quota.projected(
                measured,
                "bigquery",
                "storage-lifetime",
                float(plan.logical_bytes()),
                "this publication's logical bytes",
            )
            gate_report = quota_gate(
                measured,
                "bigquery",
                essential=args.essential,
                large=is_large(source, size),
                required=("storage-lifetime",),
            )
            receipt = bq_publication.publish(
                plan,
                adapter,
                session.bigquery(settings),  # a separate client verifies
                session.firestore(ledger_settings),
                session.firestore(ledger_settings),
            )
            emit({**context, **receipt.describe(), "quota_gate": gate_report}, args.receipt)
        elif args.command == "verify":
            source, _ = pinned_source(args, environ, root)
            plan = bq_publication.TablePlan.build(source, settings)
            ledger = session.firestore(resolve_firestore(environ=environ, root=root))
            outcome = bq_publication.reverify(plan, adapter, ledger)
            emit({**context, **outcome}, args.output)
            if outcome["status"] != "verified":
                raise SystemExit(EXIT_REJECTED)
        elif args.command == "publications":
            ledger = session.firestore(resolve_firestore(environ=environ, root=root))
            entries = bq_publication.ledger_entries(ledger)
            for entry in entries:
                exists = adapter.table_info(str(entry.get("table"))) is not None
                entry["table_status"] = "present" if exists else "expired-or-deleted"
            emit({"status": "listed", **context, "publications": entries}, args.output)
        else:
            if not 1 <= args.max_rows <= MAX_ROWS:
                raise ValueError(f"--max-rows must be from 1 to {MAX_ROWS}.")
            result = adapter.query(args.sql, _parameters(args.params), max_rows=args.max_rows)
            emit(
                {
                    "status": "queried",
                    **context,
                    "plan": result.plan.describe(),
                    "job": result.job.describe(),
                    "columns": list(result.columns),
                    "rows": [_jsonable_row(row) for row in result.rows],
                    "truncated": result.truncated,
                },
                args.output,
            )

    run(body, sessions)


def _filters(raw: list[list[str]] | None) -> list[tuple[str, str, object]]:
    """``--where FIELD OP JSON_VALUE`` (repeatable)."""
    filters: list[tuple[str, str, object]] = []
    for field_path, operator, value in raw or []:
        if operator not in OPERATORS:
            raise ValueError(f"--where operator must be one of {', '.join(sorted(OPERATORS))}.")
        parsed: Any = json.loads(value)
        filters.append((field_path, operator, parsed))
    return filters


def firestore_main(
    argv: list[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    hooks: Hooks | None = None,
    now: Now = _utc_now,
) -> None:
    """``firestore inspect | query | publish | verify``."""
    parser = argparse.ArgumentParser(prog="data-platform-lab firestore", allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    look = commands.add_parser("inspect", help="Database metadata, collections, publications.")
    look.add_argument(
        "--counts",
        action="store_true",
        help="Count documents per collection (one read per 1,000 index entries each).",
    )
    look.add_argument("--output", type=Path)
    query = commands.add_parser("query", help="One bounded, filtered, ordered page.")
    query.add_argument("--collection", required=True)
    query.add_argument("--where", nargs=3, action="append", metavar=("FIELD", "OP", "JSON"))
    query.add_argument("--order-by")
    query.add_argument("--descending", action="store_true")
    query.add_argument("--limit", type=int, default=20)
    query.add_argument("--after", help="The last document ID of the previous page.")
    query.add_argument("--output", type=Path)
    pub = commands.add_parser(
        "publish", help="Plan, or with --apply write, verify and accept, one pinned table."
    )
    _add_publish_arguments(pub)
    pub.add_argument("--batch-size", type=int, default=MAX_BATCH)
    check = commands.add_parser("verify", help="Re-verify an accepted publication (read-only).")
    add_pin_arguments(check)
    check.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    root = default_root(environ)
    active = hooks or Hooks()
    sessions: list[Session] = []

    def body() -> None:
        settings = resolve_firestore(environ=environ, root=root)
        if args.command == "publish":
            if not 1 <= args.batch_size <= MAX_BATCH:
                raise ValueError(f"--batch-size must be from 1 to {MAX_BATCH}.")
            source, size = pinned_source(args, environ, root)
            plan = DocumentPlan.build(source)
            storage = estimated_storage(plan.collection, plan.documents)
            planned: dict[str, object] = {
                **plan.describe(),
                "estimated_storage_bytes": storage,
                "estimated_writes": len(plan.documents) + 2,  # documents, contract, ledger
                "schema_enforcement": "client: contract recorded in dpl_contracts",
                "large": is_large(source, size),
            }
            if not args.apply:
                emit(
                    {
                        "status": "planned",
                        **planned,
                        "next": "add --apply to write, verify and accept (needs credentials)",
                    },
                    args.receipt,
                )
                return
        session = Session(settings.project, active)
        sessions.append(session)
        billing, warnings = session.billing(write=args.command == "publish")
        store = session.firestore(settings)
        context: dict[str, object] = {
            "project": settings.project.project_id,
            "database": settings.database,
            **billing.describe(),
            "warnings": warnings,
        }
        if args.command == "inspect":
            names = store.collection_names()
            collections: list[dict[str, object]] = [{"collection": name} for name in names]
            if args.counts:
                for item in collections:
                    item["documents"] = store.count(str(item["collection"]))
            emit(
                {
                    "status": "inspected",
                    **context,
                    "metadata": store.database(),
                    "collections": collections,
                    "publications": store.ledger() if "dpl_publications" in names else [],
                },
                args.output,
            )
        elif args.command == "publish":
            measured, _ = quota.firestore_measurements(
                session.transport, settings, now=now(), store=store
            )
            measured = quota.projected(
                measured, "firestore", "storage", float(storage), "this publication's estimate"
            )
            measured = quota.projected(
                measured,
                "firestore",
                "document-writes",
                float(len(plan.documents) + 2),
                "this publication's writes",
            )
            gate_report = quota_gate(
                measured,
                "firestore",
                essential=args.essential,
                large=is_large(source, size),
                required=("storage",),  # Daily operations need Monitoring, which needs billing.
            )
            receipt = publish_documents(
                plan,
                store,
                session.firestore(settings),
                batch_size=args.batch_size,
                annotations={"estimated_storage_bytes": storage},
            )
            emit(
                {**context, **receipt.describe(), **planned, "quota_gate": gate_report},
                args.receipt,
            )
        elif args.command == "verify":
            source, _ = pinned_source(args, environ, root)
            plan = DocumentPlan.build(source)
            entry = store.ledger_get(plan.ledger_id)
            if entry is None:
                raise Rejected("No accepted publication exists for these pins.")
            if (
                entry.get("content_sha256") != plan.content_sha256
                or entry.get("collection") != plan.collection
            ):
                raise Rejected("The ledger records different content for these pins.")
            emit(
                {
                    **context,
                    "status": "verified",
                    "collection": plan.collection,
                    "documents": len(plan.documents),
                    "content_sha256": plan.content_sha256,
                    "accepted_at": entry.get("accepted_at"),
                    "gates": verify_documents(plan, store),
                },
                args.output,
            )
        else:
            if not 1 <= args.limit <= MAX_READ:
                raise ValueError(f"--limit must be from 1 to {MAX_READ}.")
            page = store.query(
                args.collection,
                filters=_filters(args.where),
                order_by=args.order_by,
                descending=args.descending,
                limit=args.limit,
                after=args.after,
            )
            emit({"status": "queried", **context, **page.describe()}, args.output)

    run(body, sessions)
