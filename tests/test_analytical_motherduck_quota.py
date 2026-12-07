"""MotherDuck consumption figures, against an in-process stand-in for the service.

One in-memory DuckDB database plays MotherDuck, after the stand-in of the lab's ``motherduck``
command tests: ``md_information_schema`` is an attached in-memory catalogue holding
``storage_info``, ``compute_usage`` and ``query_history``, with rows from this month and from
the month before. Each figure is read through a read-only remote engine, as the quota report
does. A Lite plan is played by refusing the usage tables with MotherDuck's plan message. The
clock is fixed so that every measurement can be compared whole. No test needs a token, network
access or the provider registry, except where a test assesses the measurements against the
documented MotherDuck quotas; every name is a neutral example.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, tzinfo
from typing import Any

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Action, Basis, Measurement

from data_platform_connectors.analytical.engine import AnalyticalEngine, Policy
from data_platform_connectors.analytical.motherduck import quota
from data_platform_connectors.analytical.motherduck.quota import (
    ACTIVITY_SQL,
    COMPUTE_SQL,
    STORAGE_SQL,
    activity,
    measure,
)
from data_platform_connectors.providers import registry
from data_platform_connectors.providers.documented import MOTHERDUCK

duckdb = pytest.importorskip("duckdb")

NOW = datetime(2026, 12, 7, 10, 30, 15, 987654, tzinfo=UTC)
MEASURED_AT = "2026-12-07T10:30:15+00:00"
LAST_MONTH = "date_trunc('month', now()) - INTERVAL 1 DAY"
PLAN_REFUSAL = "Query History is not available on your plan."
UNAVAILABLE = "not available on this MotherDuck plan"
UNEXPOSED = [
    Measurement("motherduck", "users", None, "users", "not exposed over SQL", MEASURED_AT),
    Measurement(
        "motherduck", "service-accounts", None, "accounts", "not exposed over SQL", MEASURED_AT
    ),
]


class Error(Exception):
    """Stands in for ``duckdb.Error`` carrying MotherDuck's plan message."""


class PermissionException(Exception):
    """Mirrors ``duckdb.PermissionException``: the engine keeps the class name only."""


class Session:
    """One cursor on the shared database; refuses statements that name a refused table."""

    def __init__(self, service: Service) -> None:
        self._service = service
        self._cursor = service.database.cursor()

    def execute(self, sql: str, parameters: list[object] | None = None) -> Any:
        self._service.statements.append(sql)
        for table, error in self._service.refused.items():
            if table in sql:
                raise error
        return self._cursor.execute(sql, parameters)

    def extract_statements(self, query: str) -> Any:
        return self._cursor.extract_statements(query)

    def close(self) -> None:
        self._cursor.close()


class Service:
    """The stand-in: ``md_information_schema`` with two owned databases and a month of use."""

    def __init__(self) -> None:
        self.database = duckdb.connect(":memory:")
        self.statements: list[str] = []
        self.refused: dict[str, Exception] = {}
        self.database.execute("ATTACH ':memory:' AS md_information_schema")
        for ddl in (
            "CREATE TABLE md_information_schema.main.storage_info (database_name VARCHAR, "
            "active_bytes BIGINT, historical_bytes BIGINT, retained_for_clone_bytes BIGINT, "
            "failsafe_bytes BIGINT)",
            "INSERT INTO md_information_schema.main.storage_info VALUES "
            "('example_db', 12288, 1024, 512, 256), "
            "('example_archive', 4096, NULL, NULL, NULL)",
            "CREATE TABLE md_information_schema.main.compute_usage (start_time TIMESTAMPTZ, "
            "uptime_seconds DECIMAL(18,3), duckling_size_multiplier DOUBLE, "
            "duckling_size VARCHAR)",
            "INSERT INTO md_information_schema.main.compute_usage VALUES "
            "(now(), 720, 1.0, 'Pulse'), (now(), 360, 2.0, 'Standard'), "
            "(now(), 360, 1.0, 'Pulse'), "
            f"({LAST_MONTH}, 7200, 4.0, 'Jumbo')",
            "CREATE TABLE md_information_schema.main.query_history (start_time TIMESTAMPTZ, "
            "execution_time INTERVAL, bytes_uploaded UBIGINT, bytes_downloaded UBIGINT)",
            "INSERT INTO md_information_schema.main.query_history VALUES "
            "(now(), INTERVAL 1500 MILLISECOND, 2048, 512), "
            "(now(), INTERVAL 500 MILLISECOND, 0, 1024), "
            f"({LAST_MONTH}, INTERVAL 90 SECOND, 999, 999)",
        ):
            self.database.execute(ddl)

    def engine(self) -> AnalyticalEngine:
        return AnalyticalEngine(Policy.REMOTE, lambda: Session(self), read_only=True)


class _Clock:
    """Replaces the quota module's ``datetime``: ``now`` is fixed and must be asked for UTC."""

    @staticmethod
    def now(tz: tzinfo | None = None) -> datetime:
        assert tz is UTC
        return NOW


@pytest.fixture
def service() -> Iterator[Service]:
    fake = Service()
    yield fake
    fake.database.close()


@pytest.fixture
def engine(service: Service) -> Iterator[AnalyticalEngine]:
    remote = service.engine()
    yield remote
    remote.close()


@pytest.fixture(autouse=True)
def clock(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(quota, "datetime", _Clock)


@pytest.fixture(autouse=True)
def nothing_registered(monkeypatch: pytest.MonkeyPatch) -> None:
    """An empty registry, restored afterwards: measuring never consults it."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})


def test_every_figure_is_read_with_its_basis(service: Service, engine: AnalyticalEngine) -> None:
    measurements, observations = measure(engine)
    assert measurements == [
        Measurement(
            "motherduck",
            "storage",
            18176.0,
            "bytes",
            "storage_info over 2 owned database(s)",
            MEASURED_AT,
            Basis.LOWER_BOUND,
        ),
        Measurement(
            "motherduck",
            "compute",
            0.5,
            "cu-hours",
            "compute_usage uptime x size multiplier, 3 session(s) this month",
            MEASURED_AT,
            Basis.ESTIMATED,
        ),
        *UNEXPOSED,
    ]
    assert observations == {"duckling_sizes_this_month": ["Pulse", "Standard"]}
    assert service.statements == [STORAGE_SQL, COMPUTE_SQL]


def test_the_measurements_fit_the_documented_quotas(engine: AnalyticalEngine) -> None:
    registry.install_providers({MOTHERDUCK.provider_id: MOTHERDUCK})
    measurements, _ = measure(engine)
    actions = {item.quota.metric: item.action for item in registry.assess(measurements)}
    assert actions == {
        "storage": Action.OK,
        "compute": Action.OK,
        "users": Action.UNKNOWN,
        "service-accounts": Action.UNKNOWN,
    }


def test_this_month_s_activity_is_observed(service: Service, engine: AnalyticalEngine) -> None:
    assert activity(engine) == {
        "status": "observed",
        "queries": 2,
        "execution_seconds": 2.0,
        "bytes_uploaded": 2048,
        "bytes_downloaded": 1536,
        "basis": "query_history: wall-clock time and client transfer, not metered compute",
    }
    assert service.statements == [ACTIVITY_SQL]


def test_on_lite_compute_and_activity_are_unknown(
    service: Service, engine: AnalyticalEngine
) -> None:
    for table in ("compute_usage", "query_history"):
        service.refused[table] = Error(f"MDExternalException: {PLAN_REFUSAL}")
    measurements, observations = measure(engine)
    assert measurements[0].value == 18176.0
    assert measurements[1:] == [
        Measurement("motherduck", "compute", None, "cu-hours", UNAVAILABLE, MEASURED_AT),
        *UNEXPOSED,
    ]
    assert observations == {}
    assert activity(engine) == {"status": "unknown", "error": UNAVAILABLE, "error_kind": "Error"}


def test_a_refused_storage_figure_is_unknown_never_zero(
    service: Service, engine: AnalyticalEngine
) -> None:
    service.refused["storage_info"] = PermissionException("refused")
    measurements, _ = measure(engine)
    assert measurements[0] == Measurement(
        "motherduck",
        "storage",
        None,
        "bytes",
        "the operation is not permitted under this policy",
        MEASURED_AT,
    )
    assert measurements[1].value == 0.5


def test_a_month_without_sessions_or_queries_reads_zero(
    service: Service, engine: AnalyticalEngine
) -> None:
    service.database.execute("DELETE FROM md_information_schema.main.compute_usage")
    service.database.execute("DELETE FROM md_information_schema.main.query_history")
    service.database.execute("DELETE FROM md_information_schema.main.storage_info")
    measurements, observations = measure(engine)
    assert [(item.metric, item.value, item.method) for item in measurements[:2]] == [
        ("storage", 0.0, "storage_info over 0 owned database(s)"),
        ("compute", 0.0, "compute_usage uptime x size multiplier, 0 session(s) this month"),
    ]
    assert observations == {"duckling_sizes_this_month": []}
    observed = activity(engine)
    assert (observed["queries"], observed["execution_seconds"]) == (0, 0.0)
    assert (observed["bytes_uploaded"], observed["bytes_downloaded"]) == (0, 0)


def test_the_quota_queries_are_single_selects(engine: AnalyticalEngine) -> None:
    for sql in (STORAGE_SQL, COMPUTE_SQL, ACTIVITY_SQL):
        assert engine.statement_types(sql) == ("SELECT",)
