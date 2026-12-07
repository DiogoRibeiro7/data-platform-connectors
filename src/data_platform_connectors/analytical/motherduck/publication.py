"""Publish one pinned Parquet table to MotherDuck with full reconciliation.

Data path: the curated R2 archive -> this process (read with the ``curated-read`` role and
checked against the catalogue's Parquet SHA-256) -> an Arrow table -> MotherDuck through a
hybrid connection. MotherDuck never receives R2 credentials and never reads the archive.

* **Content-addressed, atomic table.** ``<table>__<parquet sha256[:12]>`` is created by a
  single ``CREATE TABLE ... AS SELECT`` with explicit casts, so it either exists complete
  or not at all. A new vintage is a new table; nothing is overwritten or dropped.
* **Reconciliation** in a separate, SaaS-mode session, so the gates compute in MotherDuck:
  column names and types, row count, key uniqueness, a per-column profile (non-null count,
  minimum, maximum) compared with the source, and a canonical SHA-256 of every row.
* **Ledger.** Only then is ``dpl_publications`` written; the verifying session must see the
  entry. A replay of accepted content re-reconciles and reports ``reused``. A complete table
  without a ledger entry (an interrupted run) is reconciled and reported ``recovered``.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from importlib import import_module
from typing import Any

from data_platform_core.tables import (
    PublicationError,
    SourceTable,
    canonical_sha256,
)

from data_platform_connectors.analytical.engine import AnalyticalEngine, quote

LEDGER = "dpl_publications"
SOURCE_VIEW = "__dpl_source"
_TYPES = {
    "VARCHAR": "string",
    "SMALLINT": "int16",
    "INTEGER": "int32",
    "BIGINT": "int64",
    "DOUBLE": "float64",
    "BOOLEAN": "bool_",
    "DATE": "date32",
    "TIMESTAMP": "timestamp",
}


def ledger_ddl(database: str, schema: str) -> str:
    return (
        f"CREATE TABLE IF NOT EXISTS {quote(database)}.{quote(schema)}.{quote(LEDGER)} ("
        "dataset_id VARCHAR NOT NULL, parquet_sha256 VARCHAR NOT NULL, "
        "catalog_sha256 VARCHAR NOT NULL, content_sha256 VARCHAR NOT NULL, "
        "table_name VARCHAR NOT NULL, row_count BIGINT NOT NULL, "
        "accepted_at TIMESTAMP NOT NULL, PRIMARY KEY (dataset_id, parquet_sha256))"
    )


def arrow_table(source: SourceTable) -> Any:
    """A verified source as an Arrow table with explicit types (pyarrow is imported lazily)."""
    pa = import_module("pyarrow")
    arrays = []
    for index, (name, kind) in enumerate(source.columns):
        mapped = _TYPES.get(kind.upper())
        if mapped is None:
            raise PublicationError(f"No Arrow mapping for column {name} ({kind}).")
        factory = getattr(pa, mapped)
        arrow_type = factory("us") if kind.upper() == "TIMESTAMP" else factory()
        arrays.append(pa.array([row[index] for row in source.rows], type=arrow_type))
    return pa.Table.from_arrays(arrays, names=list(source.column_names))


@dataclass(frozen=True, slots=True)
class TablePlan:
    """What a publication writes; built without a connection."""

    source: SourceTable
    database: str
    schema: str
    content_sha256: str

    @classmethod
    def build(cls, source: SourceTable, database: str, schema: str) -> TablePlan:
        source.check_keys()
        for name, kind in source.columns:
            if kind.upper() not in _TYPES:
                raise PublicationError(f"No MotherDuck mapping for column {name} ({kind}).")
        return cls(source, database, schema, canonical_sha256(source.column_names, source.rows))

    @property
    def table(self) -> str:
        return f"{self.source.name}__{self.source.parquet_sha256[:12]}"

    def qualified(self, name: str | None = None) -> str:
        return f"{quote(self.database)}.{quote(self.schema)}.{quote(name or self.table)}"

    @property
    def columns(self) -> tuple[tuple[str, str], ...]:
        return tuple((name, kind.upper()) for name, kind in self.source.columns)

    def create_sql(self) -> str:
        casts = ", ".join(
            f"CAST({quote(name)} AS {kind}) AS {quote(name)}" for name, kind in self.columns
        )
        return f"CREATE TABLE {self.qualified()} AS SELECT {casts} FROM {quote(SOURCE_VIEW)}"

    def arrow_table(self) -> Any:
        """The source rows as an Arrow table with explicit types."""
        return arrow_table(self.source)

    def profile(self) -> list[tuple[str, int, object, object]]:
        """Per column: non-null count, minimum and maximum, from the source rows."""
        result: list[tuple[str, int, object, object]] = []
        for index, name in enumerate(self.source.column_names):
            values: list[Any] = [row[index] for row in self.source.rows if row[index] is not None]
            result.append(
                (
                    name,
                    len(values),
                    min(values) if values else None,
                    max(values) if values else None,
                )
            )
        return result

    def describe(self) -> dict[str, object]:
        return {
            "dataset_id": self.source.dataset_id,
            "catalog_sha256": self.source.catalog_sha256,
            "parquet_sha256": self.source.parquet_sha256,
            "content_sha256": self.content_sha256,
            "rows": len(self.source.rows),
            "database": self.database,
            "schema": self.schema,
            "table": self.table,
            "key": list(self.source.keys),
            "columns": [f"{name} {kind}" for name, kind in self.columns],
        }


@dataclass(frozen=True, slots=True)
class LedgerEntry:
    content_sha256: str
    table: str
    rows: int
    accepted_at: str


@dataclass(frozen=True, slots=True)
class Receipt:
    status: str
    plan: TablePlan
    gates: dict[str, str]
    started_at: str
    finished_at: str

    def describe(self) -> dict[str, object]:
        return {
            "status": self.status,
            **self.plan.describe(),
            "gates": dict(self.gates),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _same(left: object, right: object) -> bool:
    """Exact equality of a server aggregate and a source value (timestamps compared naive)."""
    if isinstance(left, datetime) and isinstance(right, datetime):
        return left.replace(tzinfo=None) == right.replace(tzinfo=None)
    if isinstance(left, date) and isinstance(right, date):
        return left.isoformat() == right.isoformat()
    return type(left) is type(right) and left == right


def table_exists(engine: AnalyticalEngine, database: str, schema: str, name: str) -> bool:
    count = engine.scalar(
        "SELECT count(*) FROM information_schema.tables "
        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?",
        (database, schema, name),
    )
    return bool(count)


def accepted(engine: AnalyticalEngine, plan: TablePlan) -> LedgerEntry | None:
    if not table_exists(engine, plan.database, plan.schema, LEDGER):
        return None
    rows = engine.query(
        f"SELECT content_sha256, table_name, row_count, CAST(accepted_at AS VARCHAR) "
        f"FROM {plan.qualified(LEDGER)} WHERE dataset_id = ? AND parquet_sha256 = ?",
        (plan.source.dataset_id, plan.source.parquet_sha256),
    ).rows
    if not rows:
        return None
    content, table, count, accepted_at = rows[0]
    return LedgerEntry(str(content), str(table), int(count), str(accepted_at))


def reconcile(plan: TablePlan, reader: AnalyticalEngine) -> dict[str, str]:
    """Every gate must pass; computed in the reader's (separate) session."""
    gates: dict[str, str] = {}
    if reader.columns(plan.database, plan.schema, plan.table) != plan.columns:
        raise PublicationError(f"Columns of {plan.table} differ from the contract.")
    gates["schema"] = "passed"
    count = reader.scalar(f"SELECT count(*) FROM {plan.qualified()}")
    if count != len(plan.source.rows):
        raise PublicationError(f"{plan.table} holds {count} rows, not the source's.")
    gates["row-count"] = "passed"
    keys = ", ".join(quote(key) for key in plan.source.keys)
    distinct = reader.scalar(
        f"SELECT count(*) FROM (SELECT DISTINCT {keys} FROM {plan.qualified()})"
    )
    if distinct != count:
        raise PublicationError(f"{plan.table} has duplicate keys.")
    gates["key-uniqueness"] = "passed"
    selections = ", ".join(
        f"count({quote(name)}), min({quote(name)}), max({quote(name)})"
        for name in plan.source.column_names
    )
    (profile_row,) = reader.query(f"SELECT {selections} FROM {plan.qualified()}").rows
    for index, (name, non_null, low, high) in enumerate(plan.profile()):
        server = profile_row[index * 3 : index * 3 + 3]
        if server[0] != non_null or not _same(server[1], low) or not _same(server[2], high):
            raise PublicationError(f"The profile of column {name} differs from the source.")
    gates["column-profile"] = "passed"
    rows = reader.query(f"SELECT * FROM {plan.qualified()}").rows
    if canonical_sha256(plan.source.column_names, rows) != plan.content_sha256:
        raise PublicationError(f"Content of {plan.table} differs from the source.")
    gates["content-sha256"] = "passed"
    return gates


def publish(
    plan: TablePlan,
    writer: AnalyticalEngine,
    reader: AnalyticalEngine,
    *,
    clock: Callable[[], str] = _now,
) -> Receipt:
    """Create (or reuse) the table, reconcile it in ``reader``'s session, then accept it."""
    started = clock()
    # Writes use qualified names, but a session attached elsewhere signals a wrong target.
    if writer.scalar("SELECT current_database()") != plan.database:
        raise PublicationError("The writing session is not attached to the target database.")
    writer.execute(ledger_ddl(plan.database, plan.schema))
    existing = accepted(reader, plan)
    if existing is not None:
        if existing.content_sha256 != plan.content_sha256 or existing.table != plan.table:
            raise PublicationError("The ledger records different content for this Parquet pin.")
        return Receipt("reused", plan, reconcile(plan, reader), started, clock())
    if table_exists(writer, plan.database, plan.schema, plan.table):
        status = "recovered"  # Created by an earlier run that did not record acceptance.
    else:
        writer.register(SOURCE_VIEW, plan.arrow_table())
        try:
            writer.execute(plan.create_sql())
        finally:
            writer.unregister(SOURCE_VIEW)
        status = "published"
    gates = reconcile(plan, reader)
    writer.execute(
        f"INSERT INTO {plan.qualified(LEDGER)} VALUES (?, ?, ?, ?, ?, ?, CAST(? AS TIMESTAMP))",
        (
            plan.source.dataset_id,
            plan.source.parquet_sha256,
            plan.source.catalog_sha256,
            plan.content_sha256,
            plan.table,
            len(plan.source.rows),
            clock().replace("+00:00", ""),
        ),
    )
    seen = accepted(reader, plan)
    if seen is None or seen.content_sha256 != plan.content_sha256:
        raise PublicationError("The verifying session cannot see the recorded acceptance.")
    gates["ledger"] = "passed"
    return Receipt(status, plan, gates, started, clock())


def latest_accepted(
    engine: AnalyticalEngine, database: str, schema: str, dataset_id: str
) -> tuple[str, str] | None:
    """The newest accepted table for a logical dataset ID, as (table, Parquet SHA-256).

    Research code names datasets, not MotherDuck tables; this is the lookup.
    """
    if not table_exists(engine, database, schema, LEDGER):
        return None
    rows = engine.query(
        f"SELECT table_name, parquet_sha256 FROM {quote(database)}.{quote(schema)}.{quote(LEDGER)} "
        "WHERE dataset_id = ? ORDER BY accepted_at DESC LIMIT 1",
        (dataset_id,),
    ).rows
    return (str(rows[0][0]), str(rows[0][1])) if rows else None


def ledger_rows(
    engine: AnalyticalEngine, database: str, schema: str
) -> Sequence[dict[str, object]]:
    """Accepted publications, newest first (value-free metadata only)."""
    if not table_exists(engine, database, schema, LEDGER):
        return []
    result = engine.query(
        "SELECT dataset_id, parquet_sha256, content_sha256, table_name, row_count, "
        f"CAST(accepted_at AS VARCHAR) AS accepted_at "
        f"FROM {quote(database)}.{quote(schema)}.{quote(LEDGER)} "
        "ORDER BY accepted_at DESC"
    )
    return [dict(zip(result.columns, row, strict=True)) for row in result.rows]
