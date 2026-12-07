"""``data-platform-lab motherduck``: checks, probes, publication, reconciliation and queries.

Every command prints one JSON document and never the token. Exit codes: 0 success,
2 configuration, 3 DuckDB or MotherDuck error, 4 rejected (account, quota or acceptance
gate, or an unsafe request).

Commands, with the operation each stands for:

* ``check`` (config check) - settings only, no connection;
* ``connect`` (health) - versions, databases, the account behind the token, schema;
* ``capabilities``, ``inspect``, ``quota``;
* ``publish`` without ``--apply`` (publication plan, no token needed) and with ``--apply``;
* ``reconcile`` (independent verification, read-only);
* ``compare`` - one aggregate under each policy;
* ``query`` - one read-only, parameterised ``SELECT`` under an explicit policy.

Policies are always explicit and never substituted: ``capabilities`` and ``publish --apply``
write through a hybrid session and verify through a separate SaaS-mode (remote) session;
``reconcile``, ``inspect`` and ``quota`` only read, remotely. A missing token is refused
before any connection, because a token-less connection would start an interactive login.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn, Protocol

from data_platform_core.config.environment import default_root
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.providers import Action, gate
from data_platform_core.tables import PublicationError

from data_platform_connectors.analytical.engine import (
    DEFAULT_POLICY,
    AnalyticalEngine,
    AnalyticalError,
    Policy,
    quote,
)
from data_platform_connectors.analytical.motherduck import capabilities, quota
from data_platform_connectors.analytical.motherduck.account import read_account, require_account
from data_platform_connectors.analytical.motherduck.publication import (
    SOURCE_VIEW,
    TablePlan,
    accepted,
    arrow_table,
    latest_accepted,
    ledger_rows,
    publish,
    reconcile,
)
from data_platform_connectors.analytical.motherduck.settings import (
    PROVIDER_ID,
    MotherDuckSettings,
    resolve_motherduck,
    resolve_target,
)
from data_platform_connectors.cli import support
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
from data_platform_connectors.providers.registry import assess

__all__ = ["EXIT_CONFIGURATION", "EXIT_DATABASE", "EXIT_REJECTED", "main"]

# (settings, policy, with_database, read_only) -> engine; tests inject their own. Local
# engines get ``None`` settings: they never need the token.
EngineFactory = Callable[[MotherDuckSettings | None, Policy, bool, bool], AnalyticalEngine]
TOKEN_WARNING = timedelta(days=14)
MAX_ROWS = 10_000
ACCEPTED = "{accepted}"
QUERY_SOURCE = "source"


class ExportReport(Protocol):
    """The record of one verified Parquet export, as ``query --parquet-out`` reports it."""

    def describe(self) -> dict[str, object]:
        """JSON-ready facts about the written file (path, rows, columns and digests)."""


class ParquetExporter(Protocol):
    """Writes one ``SELECT`` result to a new file as verified Parquet.

    The export belongs to the lakehouse (``analytical.export``), above this package, so the
    ``data-platform-lab`` entry point installs it with :func:`install_parquet_exporter`. An
    export that cannot be written or verified raises a :class:`PublicationError`.
    """

    def __call__(
        self, engine: AnalyticalEngine, sql: str, parameters: Sequence[object], path: Path
    ) -> ExportReport:
        """Write the result of ``sql`` to ``path``, verify it by reading it back, report it."""


_exporter: ParquetExporter | None = None


def install_parquet_exporter(exporter: ParquetExporter | None) -> ParquetExporter | None:
    """Export every later ``query --parquet-out`` with ``exporter``; return the one it replaces.

    ``None`` removes the exporter.
    """
    global _exporter
    previous, _exporter = _exporter, exporter
    return previous


def export_parquet(
    engine: AnalyticalEngine, sql: str, parameters: Sequence[object], path: Path
) -> ExportReport:
    """Export through the installed :class:`ParquetExporter`."""
    if _exporter is None:
        raise RuntimeError(
            "No Parquet exporter is installed; the data-platform-lab entry point installs one."
        )
    return _exporter(engine, sql, parameters, path)


def default_engines(
    settings: MotherDuckSettings | None, policy: Policy, with_database: bool, read_only: bool
) -> AnalyticalEngine:
    if policy is Policy.LOCAL:
        return AnalyticalEngine.local(read_only=read_only)
    if settings is None:
        raise ValueError("A MotherDuck engine needs settings.")
    return AnalyticalEngine.motherduck(
        settings, policy, with_database=with_database, read_only=read_only
    )


def _warnings(settings: MotherDuckSettings, plan_is_lite: bool | None) -> list[str]:
    warnings: list[str] = []
    if plan_is_lite is False:
        warnings.append("The organisation is not on the Lite plan; hosted writes are refused.")
    expiry = settings.token_expiry().expires_at
    if expiry is not None and expiry - datetime.now(UTC) < TOKEN_WARNING:
        warnings.append("The token expires within 14 days; rotate it (docs/motherduck.md).")
    return warnings


def _connect_report(
    settings: MotherDuckSettings,
    remote: AnalyticalEngine,
    hybrid: AnalyticalEngine,
    *,
    create: bool,
) -> dict[str, object]:
    health = remote.health()
    (row,) = remote.query("SELECT version(), md_version()").rows
    databases = [
        str(name)
        for (name,) in remote.query(
            "SELECT name FROM md_information_schema.databases ORDER BY name"
        ).rows
    ]
    account = read_account(hybrid)
    require_account(account, settings.organization, writes=False)
    exists = settings.database in databases
    created = False
    if not exists and create:
        require_account(account, settings.organization, writes=True)
        remote.execute(f"CREATE DATABASE IF NOT EXISTS {quote(settings.database)}")
        created = True
    elif not exists:
        raise Rejected("The database does not exist; rerun with --create-database to create it.")
    schema = bool(
        remote.scalar(
            "SELECT count(*) FROM information_schema.schemata "
            "WHERE catalog_name = ? AND schema_name = ?",
            (settings.database, settings.schema),
        )
    )
    if not schema and create:
        remote.execute(
            f"CREATE SCHEMA IF NOT EXISTS {quote(settings.database)}.{quote(settings.schema)}"
        )
    elif not schema:
        raise Rejected("The schema does not exist; rerun with --create-database to create it.")
    described = account.describe(settings.organization)
    return {
        "status": "connected",
        **settings.describe(),
        "duckdb": row[0],
        "motherduck_extension": row[1],
        "account": described,
        "databases": databases,
        "database_existed": exists,
        "database_created": created,
        "schema_existed": schema,
        "saas_mode": True,
        "round_trip_ms": health["round_trip_ms"],
        "warnings": _warnings(settings, bool(described["plan_is_lite"])),
    }


def _parameters(text: str) -> list[object]:
    try:
        values = json.loads(text)
    except ValueError:
        raise Rejected("--params must be a JSON array.") from None
    if not isinstance(values, list) or not all(
        value is None or isinstance(value, str | int | float | bool) for value in values
    ):
        raise Rejected("--params must be a JSON array of strings, numbers, booleans or null.")
    return values


def _rows(engine: AnalyticalEngine, sql: str, parameters: list[object], limit: int) -> list[Any]:
    """At most ``limit + 1`` rows, streamed, so a large result is never held in memory."""
    rows: list[Any] = []
    for batch in engine.stream(sql, parameters, batch_size=limit + 1):
        names = batch.schema.names
        rows.extend([record[name] for name in names] for record in batch.to_pylist())
        if len(rows) > limit:
            break
    return rows


def main(
    argv: list[str] | None = None,
    *,
    environ: Mapping[str, str] | None = None,
    engines: EngineFactory = default_engines,
) -> None:
    parser = argparse.ArgumentParser(prog="data-platform-lab motherduck", allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="Validate settings; no connection.")
    connect = commands.add_parser("connect", help="Connect (SaaS mode) and report the account.")
    connect.add_argument(
        "--create-database", action="store_true", help="Create the database if it is missing."
    )
    probes = commands.add_parser("capabilities", help="Documented versus verified capabilities.")
    probes.add_argument("--output", type=Path)
    look = commands.add_parser("inspect", help="Tables and accepted publications.")
    look.add_argument("--output", type=Path)
    usage = commands.add_parser("quota", help="Lite consumption that SQL exposes.")
    usage.add_argument("--output", type=Path)

    pub = commands.add_parser("publish", help="Preview or publish one pinned Parquet table.")
    add_pin_arguments(pub)
    pub.add_argument("--apply", action="store_true")
    pub.add_argument("--essential", action="store_true")
    pub.add_argument("--receipt", type=Path)
    rec = commands.add_parser("reconcile", help="Re-reconcile an accepted table (read-only).")
    add_pin_arguments(rec)
    rec.add_argument("--output", type=Path)
    cmp_ = commands.add_parser("compare", help="Run one aggregate under each policy.")
    add_pin_arguments(cmp_)
    cmp_.add_argument("--output", type=Path)

    ask = commands.add_parser("query", help="Run one read-only SELECT under an explicit policy.")
    ask.add_argument("--sql", required=True)
    ask.add_argument("--params", default="[]", help="JSON array of parameters for ? markers.")
    ask.add_argument(
        "--policy", choices=[item.value for item in Policy], default=DEFAULT_POLICY.value
    )
    ask.add_argument("--max-rows", type=int, default=100, help=f"Rows printed (1-{MAX_ROWS}).")
    ask.add_argument("--explain", action="store_true", help="Report where operators run.")
    ask.add_argument("--parquet-out", type=Path, help="Write the full result as verified Parquet.")
    ask.add_argument(
        "--accepted", metavar="DATASET_ID", help="Replace {accepted} with its accepted table."
    )
    ask.add_argument("--dataset", help="Pinned source, registered locally as 'source'.")
    ask.add_argument("--catalog")
    ask.add_argument("--parquet")
    ask.add_argument("--backend", choices=("r2", "cache"), default="cache")
    ask.add_argument("--cache-root", type=Path, default=support.DEFAULT_CACHE)
    ask.add_argument("--output", type=Path)
    args = parser.parse_args(argv)

    root = default_root(environ)
    opened: list[AnalyticalEngine] = []

    def open_engine(
        settings: MotherDuckSettings | None,
        policy: Policy,
        *,
        with_database: bool = True,
        read_only: bool = False,
    ) -> AnalyticalEngine:
        engine = engines(settings, policy, with_database, read_only)
        opened.append(engine)
        return engine

    def fail(code: int, payload: Mapping[str, object]) -> NoReturn:
        print(json.dumps({"status": "failed", **payload}, sort_keys=True))
        raise SystemExit(code)

    def quota_gate(engine: AnalyticalEngine, *, essential: bool, large: bool) -> dict[str, object]:
        measurements, observations = quota.measure(engine)
        assessments = [item for item in assess(measurements) if item.provider_id == PROVIDER_ID]
        action = gate(assessments, essential=essential, large=large)
        report: dict[str, object] = {
            "action": action.value,
            "essential": essential,
            "large": large,
            "assessments": [item.describe() for item in assessments],
            "observations": observations,
        }
        if action is not Action.OK:
            raise Rejected(f"Quota gate refused the publication ({action.value}).")
        return report

    def run_query() -> dict[str, object]:
        policy = Policy(args.policy)
        parameters = _parameters(args.params)
        if not 1 <= args.max_rows <= MAX_ROWS:
            raise Rejected(f"--max-rows must be between 1 and {MAX_ROWS}.")
        pins = (args.dataset, args.catalog, args.parquet)
        if any(pins) and not all(pins):
            raise Rejected("--dataset, --catalog and --parquet are given together.")
        if all(pins) and policy is Policy.REMOTE:
            raise Rejected("The remote policy cannot read local data; choose local or hybrid.")
        if args.accepted and policy is Policy.LOCAL:
            raise Rejected("--accepted reads MotherDuck; choose the remote or hybrid policy.")
        # The local policy needs neither the token nor the MotherDuck extension.
        settings = (
            None if policy is Policy.LOCAL else resolve_motherduck(environ=environ, root=root)
        )
        engine = open_engine(settings, policy, read_only=True)
        sql = args.sql
        report: dict[str, object] = {"status": "queried", "policy": policy.value}
        if args.accepted:
            assert settings is not None
            if ACCEPTED not in sql:
                raise Rejected(f"--accepted needs {ACCEPTED} in the SQL.")
            found = latest_accepted(engine, settings.database, settings.schema, args.accepted)
            if found is None:
                raise Rejected("No accepted MotherDuck table exists for that dataset.")
            table, parquet_sha256 = found
            qualified = f"{quote(settings.database)}.{quote(settings.schema)}.{quote(table)}"
            sql = sql.replace(ACCEPTED, qualified)
            report["accepted"] = {
                "dataset_id": args.accepted,
                "table": table,
                "parquet_sha256": parquet_sha256,
            }
        if all(pins):
            source, _ = pinned_source(args, environ, root)
            engine.register(QUERY_SOURCE, arrow_table(source))
            report["source"] = {
                "view": QUERY_SOURCE,
                "dataset_id": source.dataset_id,
                "parquet_sha256": source.parquet_sha256,
                "rows": len(source.rows),
            }
        rows = _rows(engine, sql, parameters, args.max_rows)
        report["rows"] = rows[: args.max_rows]
        report["rows_returned"] = min(len(rows), args.max_rows)
        report["truncated"] = len(rows) > args.max_rows
        if args.explain:
            report["execution"] = engine.explain(sql, parameters).describe()
        if args.parquet_out is not None:
            report["parquet"] = export_parquet(engine, sql, parameters, args.parquet_out).describe()
        return report

    try:
        if args.command == "query":
            emit(run_query(), args.output)
            return
        if args.command == "publish" and not args.apply:
            # A preview never connects, so it needs the target but not the token.
            database, schema = resolve_target(environ=environ, root=root)
            source, _ = pinned_source(args, environ, root)
            emit(
                {"status": "preview", "plan": TablePlan.build(source, database, schema).describe()}
            )
            return
        settings = resolve_motherduck(environ=environ, root=root)
        if args.command == "check":
            emit({"status": "valid", **settings.describe(), "warnings": _warnings(settings, None)})
        elif args.command == "connect":
            remote = open_engine(settings, Policy.REMOTE, with_database=False)
            hybrid = open_engine(settings, Policy.HYBRID, with_database=False)
            emit(_connect_report(settings, remote, hybrid, create=args.create_database))
        elif args.command == "capabilities":
            remote = open_engine(settings, Policy.REMOTE)
            hybrid = open_engine(settings, Policy.HYBRID)
            account = read_account(hybrid)
            require_account(account, settings.organization, writes=True)
            report = capabilities.discover(settings, remote, hybrid).describe()
            emit({**report, "account": account.describe(settings.organization)}, args.output)
        elif args.command == "inspect":
            remote = open_engine(settings, Policy.REMOTE, read_only=True)
            emit(
                {
                    "status": "inspected",
                    "database": settings.database,
                    "schema": settings.schema,
                    "tables": remote.tables(settings.database, settings.schema),
                    "publications": list(ledger_rows(remote, settings.database, settings.schema)),
                },
                args.output,
            )
        elif args.command == "quota":
            remote = open_engine(settings, Policy.REMOTE, read_only=True)
            measurements, observations = quota.measure(remote)
            observations["query_activity"] = quota.activity(remote)
            try:
                hybrid = open_engine(settings, Policy.HYBRID, with_database=False, read_only=True)
                observations["account"] = read_account(hybrid).describe(settings.organization)
            except AnalyticalError as error:
                observations["account"] = {"status": "unknown", "error_kind": error.kind}
            observations["token_expiry"] = settings.token_expiry().describe()
            assessments = [
                item.describe() for item in assess(measurements) if item.provider_id == PROVIDER_ID
            ]
            emit(
                {"provider": PROVIDER_ID, "assessments": assessments, "observations": observations},
                args.output,
            )
        elif args.command == "publish":
            source, size = pinned_source(args, environ, root)
            plan = TablePlan.build(source, settings.database, settings.schema)
            reader = open_engine(settings, Policy.REMOTE)
            writer = open_engine(settings, Policy.HYBRID)
            require_account(read_account(writer), settings.organization, writes=True)
            quota_report = quota_gate(
                reader, essential=args.essential, large=is_large(source, size)
            )
            receipt = publish(plan, writer, reader)
            emit(
                {**receipt.describe(), "provider": PROVIDER_ID, "quota_gate": quota_report},
                args.receipt,
            )
        elif args.command == "reconcile":
            source, _ = pinned_source(args, environ, root)
            plan = TablePlan.build(source, settings.database, settings.schema)
            reader = open_engine(settings, Policy.REMOTE, read_only=True)
            entry = accepted(reader, plan)
            if entry is None:
                raise Rejected("No accepted publication exists for these pins.")
            if entry.content_sha256 != plan.content_sha256 or entry.table != plan.table:
                raise Rejected("The ledger records different content for these pins.")
            emit(
                {
                    "status": "reconciled",
                    "dataset_id": source.dataset_id,
                    "table": plan.table,
                    "rows": len(source.rows),
                    "content_sha256": plan.content_sha256,
                    "accepted_at": entry.accepted_at,
                    "gates": reconcile(plan, reader),
                },
                args.output,
            )
        else:
            source, _ = pinned_source(args, environ, root)
            plan = TablePlan.build(source, settings.database, settings.schema)
            remote = open_engine(settings, Policy.REMOTE, read_only=True)
            if accepted(remote, plan) is None:
                raise Rejected("Publish and accept the table before comparing policies.")
            emit(
                _compare(
                    plan,
                    open_engine(settings, Policy.LOCAL, read_only=True),
                    remote,
                    open_engine(settings, Policy.HYBRID, read_only=True),
                ),
                args.output,
            )
    except ConfigurationError as error:
        fail(EXIT_CONFIGURATION, error.describe())
    except AnalyticalError as error:
        fail(
            EXIT_DATABASE,
            {"error": str(error), "policy": error.policy.value, "kind": error.kind},
        )
    except (Rejected, PublicationError) as error:
        fail(EXIT_REJECTED, {"error": str(error)})
    finally:
        for engine in opened:
            engine.close()


def _aggregate_sql(plan: TablePlan, relation: str) -> tuple[str, str]:
    group = plan.source.keys[0]
    numeric = [
        (0 if kind == "DOUBLE" else 1, name)
        for name, kind in plan.columns
        if kind in {"DOUBLE", "INTEGER", "BIGINT", "SMALLINT"} and name not in plan.source.keys
    ]
    if not numeric:
        raise Rejected("The table has no numeric column to aggregate.")
    measure = min(numeric)[1]
    sql = (
        f"SELECT {quote(group)}, count(*), count({quote(measure)}), min({quote(measure)}), "
        f"max({quote(measure)}) FROM {relation} GROUP BY 1 ORDER BY 1"
    )
    return sql, f"count(*), count, min and max of {measure} GROUP BY {group}"


def _compare(
    plan: TablePlan, local: AnalyticalEngine, remote: AnalyticalEngine, hybrid: AnalyticalEngine
) -> dict[str, object]:
    """The same aggregate locally (pinned Parquet) and remotely (accepted table), plus a join."""
    local.register(SOURCE_VIEW, plan.arrow_table())
    local_sql, description = _aggregate_sql(plan, quote(SOURCE_VIEW))
    local_result = local.query(local_sql)
    remote_sql, _ = _aggregate_sql(plan, plan.qualified())
    remote_result = remote.query(remote_sql)
    if local_result.rows != remote_result.rows:
        raise Rejected("Local and remote aggregates differ.")
    hybrid.register(SOURCE_VIEW, plan.arrow_table())
    keys = ", ".join(quote(key) for key in plan.source.keys)
    join_sql = (
        f"SELECT count(*) FROM {quote(SOURCE_VIEW)} s JOIN {plan.qualified()} r USING ({keys})"
    )
    joined = hybrid.query(join_sql)
    matched = joined.rows[0][0]
    if matched != len(plan.source.rows):
        raise Rejected("The hybrid join did not match every source row.")
    return {
        "status": "compared",
        "table": plan.table,
        "aggregate": description,
        "groups": len(local_result.rows),
        "results_match": True,
        "policies": {
            "local": {
                "relation": "pinned Parquet (Arrow)",
                "elapsed_ms": round(local_result.elapsed_ms, 1),
                "execution": local.explain(local_sql).describe(),
            },
            "remote": {
                "relation": "accepted MotherDuck table",
                "elapsed_ms": round(remote_result.elapsed_ms, 1),
                "execution": remote.explain(remote_sql).describe(),
            },
            "hybrid": {
                "relation": "local Arrow joined with the MotherDuck table on the key",
                "matched_rows": matched,
                "elapsed_ms": round(joined.elapsed_ms, 1),
                "execution": hybrid.explain(join_sql).describe(),
            },
        },
    }
