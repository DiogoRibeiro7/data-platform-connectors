"""Publish one verified Parquet table to a MySQL-protocol database, idempotently.

Design:

* **Content-addressed, immutable tables.** A table is named ``<name>__<parquet sha256[:12]>``
  and is never updated, truncated or dropped by a publication. A new vintage is a new table.
* **Acceptance ledger.** ``dpl_publications`` records a table only after an independent
  reader has verified it. Consumers look up the accepted table there.
* **Idempotent replay.** Publishing content that is already accepted re-verifies it and
  returns a ``reused`` receipt without writing.
* **No deletion.** The writer identity needs no ``DROP``, ``DELETE`` or ``UPDATE``. When a
  previous attempt left an unaccepted table, it is verified: if complete, it is accepted
  (``recovered``); otherwise the next attempt uses a fresh name (``_r2``...) and the
  incomplete table is reported as an orphan for an administrator to remove.
* **Acceptance gates.** Schema (names, order, type families), row count and a canonical
  SHA-256 of every row must match the source, read back through a separate identity.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from data_platform_core.tables import PublicationError, SourceTable, canonical_sha256

from data_platform_connectors.parquet import read_parquet_rows  # re-exported only
from data_platform_connectors.relational.mysql.client import (
    MySQLClient,
    Row,
    as_int,
    quote_identifier,
)
from data_platform_connectors.relational.mysql.types import family, mysql_type

__all__ = [
    "LEDGER",
    "LedgerEntry",
    "MySQLSink",
    "MySQLVerifier",
    "PublicationError",
    "PublicationPlan",
    "Receipt",
    "SourceTable",
    "canonical_sha256",
    "publish",
    "read_parquet_rows",
    "verify",
]

LEDGER = "dpl_publications"
MAX_ATTEMPTS = 9

LEDGER_DDL = f"""CREATE TABLE IF NOT EXISTS {quote_identifier(LEDGER)} (
  `dataset_id` VARCHAR(128) NOT NULL,
  `parquet_sha256` CHAR(64) NOT NULL,
  `catalog_sha256` CHAR(64) NOT NULL,
  `content_sha256` CHAR(64) NOT NULL,
  `table_name` VARCHAR(64) NOT NULL,
  `row_count` BIGINT NOT NULL,
  `accepted_at` DATETIME(6) NOT NULL,
  PRIMARY KEY (`dataset_id`, `parquet_sha256`),
  UNIQUE KEY `uk_table_name` (`table_name`)
)"""


@dataclass(frozen=True, slots=True)
class PublicationPlan:
    """What a publication will create; computed without any database connection."""

    source: SourceTable
    content_sha256: str

    @classmethod
    def build(cls, source: SourceTable) -> PublicationPlan:
        source.check_keys()
        return cls(source, canonical_sha256(source.column_names, source.rows))

    def table_name(self, attempt: int = 1) -> str:
        if not 1 <= attempt <= MAX_ATTEMPTS:
            raise PublicationError("Attempt number out of range.")
        base = f"{self.source.name}__{self.source.parquet_sha256[:12]}"
        return base if attempt == 1 else f"{base}_r{attempt}"

    def ddl(self, table: str) -> str:
        definitions = [
            f"{quote_identifier(name)} {mysql_type(kind, key=name in self.source.keys)}"
            + (" NOT NULL" if name in self.source.keys else "")
            for name, kind in self.source.columns
        ]
        keys = ", ".join(quote_identifier(key) for key in self.source.keys)
        definitions.append(f"PRIMARY KEY ({keys})")
        return f"CREATE TABLE {quote_identifier(table)} (\n  " + ",\n  ".join(definitions) + "\n)"

    def expected_families(self) -> list[tuple[str, str]]:
        return [
            (name, family(mysql_type(kind, key=name in self.source.keys)))
            for name, kind in self.source.columns
        ]

    def describe(self) -> dict[str, object]:
        return {
            "dataset_id": self.source.dataset_id,
            "catalog_sha256": self.source.catalog_sha256,
            "parquet_sha256": self.source.parquet_sha256,
            "content_sha256": self.content_sha256,
            "rows": len(self.source.rows),
            "table": self.table_name(),
            "keys": list(self.source.keys),
            "ddl": self.ddl(self.table_name()),
        }


@dataclass(frozen=True, slots=True)
class LedgerEntry:
    dataset_id: str
    parquet_sha256: str
    catalog_sha256: str
    content_sha256: str
    table: str
    rows: int
    accepted_at: str


class Sink(Protocol):
    """Writer-side operations (create, insert, record acceptance)."""

    def ensure_ledger(self) -> None: ...

    def accepted(self, dataset_id: str, parquet_sha256: str) -> LedgerEntry | None: ...

    def table_exists(self, table: str) -> bool: ...

    def create_table(self, ddl: str) -> None: ...

    def insert(
        self, table: str, columns: Sequence[str], rows: Sequence[Row], batch_size: int
    ) -> int: ...

    def record(self, entry: LedgerEntry) -> None: ...


class Verifier(Protocol):
    """Reader-side operations, run as a different identity from the sink."""

    def column_types(self, table: str) -> list[tuple[str, str]]: ...

    def read_rows(self, table: str, columns: Sequence[str]) -> list[Row]: ...

    def accepted(self, dataset_id: str, parquet_sha256: str) -> LedgerEntry | None: ...


@dataclass(frozen=True, slots=True)
class Receipt:
    """Outcome of one publication; written only after acceptance (or reuse)."""

    status: str
    plan: PublicationPlan
    table: str
    rows_written: int
    gates: dict[str, str]
    orphans: tuple[str, ...]
    started_at: str
    finished_at: str

    def describe(self) -> dict[str, object]:
        return {
            "status": self.status,
            "dataset_id": self.plan.source.dataset_id,
            "catalog_sha256": self.plan.source.catalog_sha256,
            "parquet_sha256": self.plan.source.parquet_sha256,
            "content_sha256": self.plan.content_sha256,
            "table": self.table,
            "rows": len(self.plan.source.rows),
            "rows_written": self.rows_written,
            "gates": dict(self.gates),
            "orphans": list(self.orphans),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def verify(plan: PublicationPlan, verifier: Verifier, table: str) -> dict[str, str]:
    """Run every acceptance gate against ``table`` as the verifier identity; raise on failure."""
    gates: dict[str, str] = {}
    actual = [(name, family(kind)) for name, kind in verifier.column_types(table)]
    if actual != plan.expected_families():
        raise PublicationError(f"Schema of {table} differs from the contract.")
    gates["schema"] = "passed"
    rows = verifier.read_rows(table, plan.source.column_names)
    if len(rows) != len(plan.source.rows):
        raise PublicationError(f"Row count of {table} differs from the source.")
    gates["row-count"] = "passed"
    if canonical_sha256(plan.source.column_names, rows) != plan.content_sha256:
        raise PublicationError(f"Content of {table} differs from the source.")
    gates["content-sha256"] = "passed"
    return gates


def _is_complete(plan: PublicationPlan, verifier: Verifier, table: str) -> bool:
    try:
        verify(plan, verifier, table)
    except PublicationError:
        return False
    return True


def publish(
    plan: PublicationPlan,
    sink: Sink,
    verifier: Verifier,
    *,
    batch_size: int = 1_000,
    clock: Callable[[], str] = _now,
) -> Receipt:
    """Create, load and verify the table, then record acceptance; or reuse an accepted one."""
    started = clock()
    source = plan.source
    sink.ensure_ledger()
    existing = sink.accepted(source.dataset_id, source.parquet_sha256)
    if existing is not None:
        if existing.content_sha256 != plan.content_sha256:
            raise PublicationError("The ledger records different content for this Parquet pin.")
        gates = verify(plan, verifier, existing.table)
        return Receipt("reused", plan, existing.table, 0, gates, (), started, clock())

    orphans: list[str] = []
    for attempt in range(1, MAX_ATTEMPTS + 1):
        table = plan.table_name(attempt)
        if not sink.table_exists(table):
            break
        if _is_complete(plan, verifier, table):
            gates = verify(plan, verifier, table)
            entry = _entry(plan, table, clock())
            sink.record(entry)
            _confirm(plan, verifier, entry)
            gates["ledger"] = "passed"
            return Receipt("recovered", plan, table, 0, gates, tuple(orphans), started, clock())
        orphans.append(table)
    else:
        raise PublicationError(
            "Every attempt name holds an incomplete table; an administrator must remove "
            "the orphans (tidb cleanup) before publishing again."
        )

    sink.create_table(plan.ddl(table))
    written = sink.insert(table, source.column_names, source.rows, batch_size)
    if written != len(source.rows):
        raise PublicationError("The sink wrote a different number of rows.")
    try:
        gates = verify(plan, verifier, table)
    except PublicationError as error:
        raise PublicationError(
            f"{error} The table {table} was not accepted and is an orphan."
        ) from None
    entry = _entry(plan, table, clock())
    sink.record(entry)
    _confirm(plan, verifier, entry)
    gates["ledger"] = "passed"
    return Receipt("published", plan, table, written, gates, tuple(orphans), started, clock())


def _entry(plan: PublicationPlan, table: str, accepted_at: str) -> LedgerEntry:
    return LedgerEntry(
        plan.source.dataset_id,
        plan.source.parquet_sha256,
        plan.source.catalog_sha256,
        plan.content_sha256,
        table,
        len(plan.source.rows),
        accepted_at,
    )


def _confirm(plan: PublicationPlan, verifier: Verifier, entry: LedgerEntry) -> None:
    seen = verifier.accepted(plan.source.dataset_id, plan.source.parquet_sha256)
    if seen is None or seen.table != entry.table or seen.content_sha256 != entry.content_sha256:
        raise PublicationError("The reader cannot see the recorded acceptance.")


# MySQL implementations ------------------------------------------------------------------


def _ledger_row(row: Row) -> LedgerEntry:
    accepted_at = row[6]
    return LedgerEntry(
        str(row[0]),
        str(row[1]),
        str(row[2]),
        str(row[3]),
        str(row[4]),
        as_int(row[5]),
        accepted_at.isoformat() if isinstance(accepted_at, datetime) else str(accepted_at),
    )


_LEDGER_SELECT = (
    "SELECT `dataset_id`, `parquet_sha256`, `catalog_sha256`, `content_sha256`, `table_name`, "
    f"`row_count`, `accepted_at` FROM {quote_identifier(LEDGER)} "
    "WHERE `dataset_id` = %s AND `parquet_sha256` = %s"
)


def _accepted(client: MySQLClient, dataset_id: str, parquet_sha256: str) -> LedgerEntry | None:
    if not client.table_exists(LEDGER):
        return None
    rows = client.query(_LEDGER_SELECT, (dataset_id, parquet_sha256))
    return _ledger_row(rows[0]) if rows else None


class MySQLSink:
    """:class:`Sink` over a writer :class:`MySQLClient`."""

    def __init__(self, client: MySQLClient) -> None:
        if client.read_only:
            raise PublicationError("The sink needs a writer client.")
        self._client = client

    def ensure_ledger(self) -> None:
        self._client.execute(LEDGER_DDL)

    def accepted(self, dataset_id: str, parquet_sha256: str) -> LedgerEntry | None:
        return _accepted(self._client, dataset_id, parquet_sha256)

    def table_exists(self, table: str) -> bool:
        return self._client.table_exists(table)

    def create_table(self, ddl: str) -> None:
        self._client.execute(ddl)

    def insert(
        self, table: str, columns: Sequence[str], rows: Sequence[Row], batch_size: int
    ) -> int:
        return self._client.insert_batches(table, columns, rows, batch_size=batch_size)

    def record(self, entry: LedgerEntry) -> None:
        self._client.execute(
            f"INSERT INTO {quote_identifier(LEDGER)} (`dataset_id`, `parquet_sha256`, "
            "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, `accepted_at`) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (
                entry.dataset_id,
                entry.parquet_sha256,
                entry.catalog_sha256,
                entry.content_sha256,
                entry.table,
                entry.rows,
                datetime.fromisoformat(entry.accepted_at).replace(tzinfo=None),
            ),
        )


class MySQLVerifier:
    """:class:`Verifier` over a read-only :class:`MySQLClient`."""

    def __init__(self, client: MySQLClient) -> None:
        if not client.read_only:
            raise PublicationError("The verifier needs a read-only client.")
        self._client = client

    def column_types(self, table: str) -> list[tuple[str, str]]:
        return self._client.columns(table)

    def read_rows(self, table: str, columns: Sequence[str]) -> list[Row]:
        names = ", ".join(quote_identifier(column) for column in columns)
        return self._client.query(f"SELECT {names} FROM {quote_identifier(table)}")

    def accepted(self, dataset_id: str, parquet_sha256: str) -> LedgerEntry | None:
        return _accepted(self._client, dataset_id, parquet_sha256)
