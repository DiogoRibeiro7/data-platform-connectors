"""Parquet -> MySQL publication: idempotent, content-addressed, verified, never destructive."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
import pytest

from data_platform_connectors.relational.mysql.client import MySQLClient
from data_platform_connectors.relational.mysql.publication import (
    LedgerEntry,
    MySQLSink,
    MySQLVerifier,
    PublicationError,
    PublicationPlan,
    SourceTable,
    canonical_sha256,
    publish,
    read_parquet_rows,
)
from data_platform_connectors.relational.mysql.types import family, mysql_type

CATALOG = "a" * 64
PARQUET = "0123456789abcdef" * 4
COLUMNS = (
    ("indicator", "VARCHAR"),
    ("country_iso3", "VARCHAR"),
    ("year", "INTEGER"),
    ("value", "DOUBLE"),
    ("reference_date", "DATE"),
)
ROWS = (
    ("NY.GDP.MKTP.CD", "PRT", 2020, 2.28e11, date(2020, 12, 31)),
    ("NY.GDP.MKTP.CD", "PRT", 2021, 2.53e11, date(2021, 12, 31)),
    ("SP.POP.TOTL", "PRT", 2020, None, date(2020, 12, 31)),
)


def _source(rows: tuple[tuple[object, ...], ...] = ROWS) -> SourceTable:
    return SourceTable(
        dataset_id="example-dataset.observations",
        name="observations",
        columns=COLUMNS,
        keys=("indicator", "country_iso3", "year"),
        catalog_sha256=CATALOG,
        parquet_sha256=PARQUET,
        rows=rows,
    )


class Database:
    """An in-memory stand-in for one MySQL database, shared by sink and verifier."""

    def __init__(self) -> None:
        self.tables: dict[str, tuple[list[tuple[str, str]], list[tuple[object, ...]]]] = {}
        self.ledger: dict[tuple[str, str], LedgerEntry] = {}
        self.statements: list[str] = []
        self.corrupt_reads = False


class MemorySink:
    def __init__(self, db: Database) -> None:
        self.db = db

    def ensure_ledger(self) -> None:
        self.db.statements.append("ensure-ledger")

    def accepted(self, dataset_id: str, parquet_sha256: str) -> LedgerEntry | None:
        return self.db.ledger.get((dataset_id, parquet_sha256))

    def table_exists(self, table: str) -> bool:
        return table in self.db.tables

    def create_table(self, ddl: str) -> None:
        name = ddl.split("`")[1]
        if name in self.db.tables:
            raise AssertionError("tables are never replaced")
        columns = [
            (line.strip().split("`")[1], line.strip().split("` ")[1].split(" NOT NULL")[0])
            for line in ddl.splitlines()[1:-1]
            if line.strip().startswith("`")
        ]
        self.db.tables[name] = ([(n, kind.rstrip(",")) for n, kind in columns], [])
        self.db.statements.append(f"create {name}")

    def insert(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[tuple[object, ...]],
        batch_size: int,
    ) -> int:
        self.db.tables[table][1].extend(rows)
        self.db.statements.append(f"insert {table} {len(rows)}")
        return len(rows)

    def record(self, entry: LedgerEntry) -> None:
        key = (entry.dataset_id, entry.parquet_sha256)
        assert key not in self.db.ledger
        self.db.ledger[key] = entry
        self.db.statements.append(f"record {entry.table}")


class MemoryVerifier:
    def __init__(self, db: Database) -> None:
        self.db = db

    def column_types(self, table: str) -> list[tuple[str, str]]:
        return list(self.db.tables[table][0])

    def read_rows(self, table: str, columns: Sequence[str]) -> list[tuple[object, ...]]:
        rows = list(reversed(self.db.tables[table][1]))  # order must not matter
        if self.db.corrupt_reads and rows:
            rows[0] = (*rows[0][:3], 0.0, rows[0][4])
        return rows

    def accepted(self, dataset_id: str, parquet_sha256: str) -> LedgerEntry | None:
        return self.db.ledger.get((dataset_id, parquet_sha256))


def _clock() -> str:
    return "2026-12-06T12:00:00+00:00"


def test_publish_then_replay_is_idempotent() -> None:
    db = Database()
    plan = PublicationPlan.build(_source())
    receipt = publish(plan, MemorySink(db), MemoryVerifier(db), clock=_clock)
    assert receipt.status == "published"
    assert receipt.table == "observations__0123456789ab"
    assert receipt.rows_written == 3
    assert receipt.gates == {
        "schema": "passed",
        "row-count": "passed",
        "content-sha256": "passed",
        "ledger": "passed",
    }
    before = list(db.statements)
    again = publish(plan, MemorySink(db), MemoryVerifier(db), clock=_clock)
    assert again.status == "reused" and again.rows_written == 0
    assert [item for item in db.statements[len(before) :] if item != "ensure-ledger"] == []
    described = receipt.describe()
    assert described["content_sha256"] == plan.content_sha256
    assert described["orphans"] == []


def test_failed_verification_is_never_accepted() -> None:
    db = Database()
    db.corrupt_reads = True
    plan = PublicationPlan.build(_source())
    with pytest.raises(PublicationError, match="orphan"):
        publish(plan, MemorySink(db), MemoryVerifier(db), clock=_clock)
    assert db.ledger == {}


def test_incomplete_previous_attempt_gets_a_new_name() -> None:
    db = Database()
    plan = PublicationPlan.build(_source())
    sink = MemorySink(db)
    sink.create_table(plan.ddl(plan.table_name()))
    sink.insert(plan.table_name(), plan.source.column_names, ROWS[:1], 100)
    receipt = publish(plan, sink, MemoryVerifier(db), clock=_clock)
    assert receipt.status == "published"
    assert receipt.table == "observations__0123456789ab_r2"
    assert receipt.orphans == ("observations__0123456789ab",)
    assert len(db.tables["observations__0123456789ab"][1]) == 1  # left for an admin


def test_complete_unaccepted_table_is_recovered_without_writing() -> None:
    db = Database()
    plan = PublicationPlan.build(_source())
    sink = MemorySink(db)
    sink.create_table(plan.ddl(plan.table_name()))
    sink.insert(plan.table_name(), plan.source.column_names, ROWS, 100)
    receipt = publish(plan, sink, MemoryVerifier(db), clock=_clock)
    assert receipt.status == "recovered" and receipt.rows_written == 0
    assert db.ledger[(plan.source.dataset_id, PARQUET)].table == plan.table_name()


def test_ledger_with_different_content_is_refused() -> None:
    db = Database()
    plan = PublicationPlan.build(_source())
    publish(plan, MemorySink(db), MemoryVerifier(db), clock=_clock)
    other = PublicationPlan.build(_source(ROWS[:2]))
    with pytest.raises(PublicationError, match="different content"):
        publish(other, MemorySink(db), MemoryVerifier(db), clock=_clock)


def test_attempts_are_bounded() -> None:
    db = Database()
    plan = PublicationPlan.build(_source())
    sink = MemorySink(db)
    for attempt in range(1, 10):
        sink.create_table(plan.ddl(plan.table_name(attempt)))
    with pytest.raises(PublicationError, match="cleanup"):
        publish(plan, sink, MemoryVerifier(db), clock=_clock)


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ((ROWS[0], ROWS[0]), "duplicate keys"),
        ((("X", None, 2020, 1.0, date(2020, 1, 1)),), "NULL"),
        ((("X" * 1_100, "PRT", 2020, 1.0, date(2020, 1, 1)),), "too long"),
    ],
)
def test_source_problems_stop_before_any_write(
    rows: tuple[tuple[object, ...], ...], message: str
) -> None:
    with pytest.raises(PublicationError, match=message):
        PublicationPlan.build(_source(rows))


def test_source_contract_validation() -> None:
    with pytest.raises(PublicationError):
        SourceTable("bad id!", "wdi", COLUMNS, ("year",), CATALOG, PARQUET, ROWS)
    with pytest.raises(PublicationError):
        SourceTable("ok.id", "wdi", COLUMNS, ("missing",), CATALOG, PARQUET, ROWS)
    with pytest.raises(PublicationError):
        SourceTable("ok.id", "wdi", COLUMNS, ("year",), "short", PARQUET, ROWS)


def test_canonical_hash_ignores_order_and_driver_types() -> None:
    columns = ("a", "b")
    assert canonical_sha256(columns, [(1, True), (2, False)]) == canonical_sha256(
        columns, [(2, 0), (1, 1)]
    )
    assert canonical_sha256(columns, [(Decimal("1.50"), None)]) == canonical_sha256(
        columns, [(Decimal("1.5"), None)]
    )
    assert canonical_sha256(columns, [(0.1, None)]) != canonical_sha256(
        columns, [(0.1000001, None)]
    )
    with pytest.raises(PublicationError):
        canonical_sha256(columns, [(float("nan"), None)])


def test_ddl_and_names() -> None:
    plan = PublicationPlan.build(_source())
    ddl = plan.ddl(plan.table_name())
    assert "`indicator` VARCHAR(255) NOT NULL" in ddl
    assert "`value` DOUBLE," in ddl
    assert "PRIMARY KEY (`indicator`, `country_iso3`, `year`)" in ddl
    assert plan.table_name(2).endswith("_r2")
    with pytest.raises(PublicationError):
        plan.table_name(10)
    assert plan.describe()["rows"] == 3


def test_type_mapping() -> None:
    assert mysql_type("VARCHAR") == "TEXT"
    assert mysql_type("VARCHAR", key=True) == "VARCHAR(255)"
    assert mysql_type("DECIMAL(18, 3)") == "DECIMAL(18,3)"
    with pytest.raises(ValueError):
        mysql_type("GEOMETRY")
    assert family("int(11)") == family("INT") == "int"
    assert family("tinyint(1)") == family("BOOLEAN") == "bool"
    assert family("varchar(255)") == family("text") == "text"
    assert family("vector(8)") == "vector"


def test_read_parquet_rows(tmp_path: Path) -> None:
    path = tmp_path / "table.parquet"
    table = pa.table(
        {
            "indicator": ["A", "B"],
            "country_iso3": ["PRT", "PRT"],
            "year": pa.array([2020, 2021], type=pa.int32()),
            "value": [1.5, None],
            "reference_date": [date(2020, 1, 1), date(2021, 1, 1)],
        }
    )
    pq.write_table(table, path)
    rows = read_parquet_rows(path, COLUMNS, 2)
    assert rows[0] == ("A", "PRT", 2020, 1.5, date(2020, 1, 1))
    with pytest.raises(PublicationError, match="row count"):
        read_parquet_rows(path, COLUMNS, 3)
    with pytest.raises(PublicationError, match="columns"):
        read_parquet_rows(path, COLUMNS[:4], 2)


def test_mysql_adapters_require_the_right_client_kind() -> None:
    def connector() -> object:
        raise AssertionError("no connection is opened")

    with pytest.raises(PublicationError):
        MySQLSink(MySQLClient(connector, read_only=True))  # type: ignore[arg-type]
    with pytest.raises(PublicationError):
        MySQLVerifier(MySQLClient(connector, read_only=False))  # type: ignore[arg-type]
