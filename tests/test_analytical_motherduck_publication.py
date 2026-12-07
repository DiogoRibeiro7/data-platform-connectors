"""Publication of one pinned table to MotherDuck, against an in-process stand-in for the service.

One shared in-memory DuckDB database plays MotherDuck: ``example_db`` is an attached in-memory
catalogue, and the writing (hybrid) and verifying (remote) engines each get their own cursor whose
default database is ``example_db``, as with ``md:example_db``. The source rows travel as an
Arrow table, so these tests need the ``motherduck`` extra (DuckDB and pyarrow). No test needs a
token or network access, and every name is a neutral example.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import date, datetime
from typing import Any

import pytest
from data_platform_core.tables import PublicationError, SourceTable

from data_platform_connectors.analytical.engine import AnalyticalEngine, Policy
from data_platform_connectors.analytical.motherduck.publication import (
    LEDGER,
    TablePlan,
    arrow_table,
    latest_accepted,
    ledger_ddl,
    ledger_rows,
    publish,
    table_exists,
)

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

DATABASE = "example_db"
SCHEMA = "main"
CATALOG = "c" * 64
PARQUET = "0123456789abcdef" * 4
COLUMNS = (
    ("region", "VARCHAR"),
    ("year", "SMALLINT"),
    ("quarter", "integer"),
    ("units", "BIGINT"),
    ("share", "DOUBLE"),
    ("final", "BOOLEAN"),
    ("day", "DATE"),
    ("loaded_at", "TIMESTAMP"),
)
ROWS: tuple[tuple[object, ...], ...] = (
    ("north", 2024, 1, 120, 0.25, True, date(2024, 3, 31), datetime(2024, 4, 1, 6, 30)),
    ("south", 2024, 1, 80, 0.75, False, date(2024, 3, 31), datetime(2024, 4, 1, 6, 30, 15)),
    ("north", 2024, 2, None, None, None, None, None),
)
ALL_GATES = ["schema", "row-count", "key-uniqueness", "column-profile", "content-sha256"]


def _source(parquet: str = PARQUET, rows: tuple[tuple[object, ...], ...] = ROWS) -> SourceTable:
    return SourceTable(
        dataset_id="example.units",
        name="example_units",
        columns=COLUMNS,
        keys=("region", "year", "quarter"),
        catalog_sha256=CATALOG,
        parquet_sha256=parquet,
        rows=rows,
    )


def _clock(minute: int) -> Callable[[], str]:
    ticks = iter(range(60))
    return lambda: f"2026-12-07T10:{minute:02d}:{next(ticks):02d}+00:00"


class Service:
    """The stand-in: one database; each session is a cursor attached to ``example_db``."""

    def __init__(self) -> None:
        self.database = duckdb.connect(":memory:")
        self.database.execute(f"ATTACH ':memory:' AS {DATABASE}")

    def connector(self, attach: bool = True) -> Callable[[], Any]:
        def connect() -> Any:
            cursor = self.database.cursor()
            if attach:
                cursor.execute(f"USE {DATABASE}")
            return cursor

        return connect

    def run(self, sql: str) -> list[tuple[Any, ...]]:
        rows: list[tuple[Any, ...]] = self.database.execute(sql).fetchall()
        return rows


@pytest.fixture
def service() -> Iterator[Service]:
    service = Service()
    yield service
    service.database.close()


@pytest.fixture
def engines(service: Service) -> Iterator[tuple[AnalyticalEngine, AnalyticalEngine]]:
    writer = AnalyticalEngine(Policy.HYBRID, service.connector())
    reader = AnalyticalEngine(Policy.REMOTE, service.connector())
    yield writer, reader
    writer.close()
    reader.close()


def test_plans_are_content_addressed_and_built_without_a_connection() -> None:
    plan = TablePlan.build(_source(), DATABASE, SCHEMA)
    assert plan.table == "example_units__0123456789ab"
    assert plan.qualified() == '"example_db"."main"."example_units__0123456789ab"'
    assert plan.columns[2] == ("quarter", "INTEGER")
    assert plan.create_sql().startswith(
        'CREATE TABLE "example_db"."main"."example_units__0123456789ab" AS SELECT '
        'CAST("region" AS VARCHAR) AS "region", '
    )
    assert plan.create_sql().endswith(' FROM "__dpl_source"')
    assert plan.profile()[3] == ("units", 2, 80, 120)
    assert plan.describe()["rows"] == 3
    assert (
        TablePlan.build(_source("f" * 64), DATABASE, SCHEMA).table == "example_units__ffffffffffff"
    )
    assert ledger_ddl(DATABASE, SCHEMA).startswith(
        'CREATE TABLE IF NOT EXISTS "example_db"."main"."dpl_publications" ('
    )


def test_unmapped_types_and_duplicate_keys_are_refused_before_any_write() -> None:
    source = SourceTable(
        dataset_id="example.amounts",
        name="amounts",
        columns=(("id", "INTEGER"), ("amount", "DECIMAL(10,2)")),
        keys=("id",),
        catalog_sha256=CATALOG,
        parquet_sha256=PARQUET,
        rows=((1, None),),
    )
    with pytest.raises(PublicationError, match=r"No MotherDuck mapping for column amount"):
        TablePlan.build(source, DATABASE, SCHEMA)
    with pytest.raises(PublicationError, match=r"No Arrow mapping for column amount"):
        arrow_table(source)
    with pytest.raises(PublicationError, match="duplicate keys"):
        TablePlan.build(_source(rows=(ROWS[0], ROWS[0])), DATABASE, SCHEMA)


def test_arrow_tables_carry_explicit_types() -> None:
    table = arrow_table(_source())
    assert [str(field.type) for field in table.schema] == [
        "string",
        "int16",
        "int32",
        "int64",
        "double",
        "bool",
        "date32[day]",
        "timestamp[us]",
    ]
    assert table.num_rows == 3


def test_a_table_is_published_reconciled_and_accepted(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    writer, reader = engines
    plan = TablePlan.build(_source(), DATABASE, SCHEMA)
    receipt = publish(plan, writer, reader, clock=_clock(0)).describe()
    assert receipt["status"] == "published"
    assert receipt["gates"] == dict.fromkeys([*ALL_GATES, "ledger"], "passed")
    assert (receipt["started_at"], receipt["finished_at"]) == (
        "2026-12-07T10:00:00+00:00",
        "2026-12-07T10:00:02+00:00",
    )
    stored = service.run(f"SELECT * FROM {plan.qualified()} ORDER BY region, quarter")
    assert stored == sorted(ROWS, key=lambda row: (str(row[0]), int(str(row[2]))))
    assert table_exists(reader, DATABASE, SCHEMA, plan.table)
    assert ledger_rows(reader, DATABASE, SCHEMA) == [
        {
            "dataset_id": "example.units",
            "parquet_sha256": PARQUET,
            "content_sha256": plan.content_sha256,
            "table_name": plan.table,
            "row_count": 3,
            "accepted_at": "2026-12-07 10:00:01",
        }
    ]
    assert latest_accepted(reader, DATABASE, SCHEMA, "example.units") == (
        plan.table,
        PARQUET,
    )


def test_a_replay_is_reconciled_again_and_reused(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    writer, reader = engines
    plan = TablePlan.build(_source(), DATABASE, SCHEMA)
    publish(plan, writer, reader, clock=_clock(0))
    receipt = publish(plan, writer, reader, clock=_clock(1)).describe()
    assert receipt["status"] == "reused"
    assert receipt["gates"] == dict.fromkeys(ALL_GATES, "passed")
    assert len(ledger_rows(reader, DATABASE, SCHEMA)) == 1


def test_a_complete_table_without_acceptance_is_recovered(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    writer, reader = engines
    plan = TablePlan.build(_source(), DATABASE, SCHEMA)
    publish(plan, writer, reader, clock=_clock(0))
    service.run(f"DELETE FROM {plan.qualified(LEDGER)}")
    receipt = publish(plan, writer, reader, clock=_clock(1)).describe()
    assert receipt["status"] == "recovered"
    assert receipt["gates"] == dict.fromkeys([*ALL_GATES, "ledger"], "passed")
    assert [row["accepted_at"] for row in ledger_rows(reader, DATABASE, SCHEMA)] == [
        "2026-12-07 10:01:01"
    ]


def test_a_new_vintage_is_a_new_table_and_the_latest_is_found(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    writer, reader = engines
    first = TablePlan.build(_source(), DATABASE, SCHEMA)
    second = TablePlan.build(_source("f" * 64), DATABASE, SCHEMA)
    publish(first, writer, reader, clock=_clock(0))
    publish(second, writer, reader, clock=_clock(1))
    assert table_exists(reader, DATABASE, SCHEMA, first.table)
    assert [row["table_name"] for row in ledger_rows(reader, DATABASE, SCHEMA)] == [
        second.table,
        first.table,
    ]
    assert latest_accepted(reader, DATABASE, SCHEMA, "example.units") == (
        second.table,
        "f" * 64,
    )
    assert latest_accepted(reader, DATABASE, SCHEMA, "example.other") is None


def test_a_table_that_differs_from_the_source_is_never_accepted(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    writer, reader = engines
    plan = TablePlan.build(_source(), DATABASE, SCHEMA)
    publish(plan, writer, reader, clock=_clock(0))
    service.run(f"DELETE FROM {plan.qualified(LEDGER)}")
    service.run(f"UPDATE {plan.qualified()} SET units = 121 WHERE units = 120")
    with pytest.raises(PublicationError, match="profile of column units differs"):
        publish(plan, writer, reader, clock=_clock(1))
    assert ledger_rows(reader, DATABASE, SCHEMA) == []


def test_a_ledger_entry_for_other_content_is_refused(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    writer, reader = engines
    plan = TablePlan.build(_source(), DATABASE, SCHEMA)
    writer.execute(ledger_ddl(DATABASE, SCHEMA))
    service.run(
        f"INSERT INTO {plan.qualified(LEDGER)} VALUES ('example.units', '{PARQUET}', "
        f"'{CATALOG}', '{'0' * 64}', '{plan.table}', 3, TIMESTAMP '2026-12-01 09:00:00')"
    )
    with pytest.raises(PublicationError, match="records different content"):
        publish(plan, writer, reader, clock=_clock(0))
    assert not table_exists(reader, DATABASE, SCHEMA, plan.table)


def test_the_writer_must_be_attached_to_the_target(service: Service) -> None:
    writer = AnalyticalEngine(Policy.HYBRID, service.connector(attach=False))
    reader = AnalyticalEngine(Policy.REMOTE, service.connector())
    plan = TablePlan.build(_source(), DATABASE, SCHEMA)
    with pytest.raises(PublicationError, match="not attached to the target database"):
        publish(plan, writer, reader, clock=_clock(0))
    assert not table_exists(reader, DATABASE, SCHEMA, LEDGER)
    assert ledger_rows(reader, DATABASE, SCHEMA) == []
    assert latest_accepted(reader, DATABASE, SCHEMA, "example.units") is None
