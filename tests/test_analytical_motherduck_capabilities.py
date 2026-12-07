"""MotherDuck capability probes and reports, against an in-process stand-in for the service.

One shared in-memory DuckDB database plays MotherDuck, after the stand-in of the lab's
``motherduck`` command tests: ``example_db`` is an attached in-memory catalogue,
``md_information_schema.databases`` lists it. The remote and the hybrid engine each get their
own cursor (so their sessions are separate) whose default database is ``example_db``, as with
``md:example_db``, and where ``md_version()`` is a macro. A remote session refuses local file
reads and the extension listing, as SaaS mode does, and ``EXPLAIN`` answers a plan with
MotherDuck's ``(L)``/``(R)`` operator markers. The hybrid-join probe registers an Arrow table,
so these tests need the ``motherduck`` extra. The report reads the provider registry, which holds
the documented MotherDuck profile here; no test needs a token or network access, and every name
is a neutral example.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Capability, Evidence
from data_platform_core.config.secrets import Secret

from data_platform_connectors import vector
from data_platform_connectors.analytical.engine import AnalyticalEngine, Policy
from data_platform_connectors.analytical.motherduck import capabilities
from data_platform_connectors.analytical.motherduck.capabilities import (
    PROBE_TABLES,
    CapabilityReport,
    ProbeResult,
    Probes,
    discover,
)
from data_platform_connectors.analytical.motherduck.settings import MotherDuckSettings
from data_platform_connectors.providers import registry
from data_platform_connectors.providers.documented import MOTHERDUCK

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

DATABASE = "example_db"
SCHEMA = "main"
TOKEN = "dpltestAAAA.dpltestBBBB.dpltestCCCC"  # shaped like a token; not a credential
SETTINGS = MotherDuckSettings(Secret(TOKEN), DATABASE, SCHEMA, None, {})
PLAN = "\n".join(
    (
        "╭─ Download Source (L) ─────╮",
        "╭─ Hash Join (L) ───────────╮",
        "╭─ Download Sink (R) ───────╮",
        "╭─ Hash Group By (R) ───────╮",
        "╭─ Seq Scan (R) ────────────╮",
    )
)
_SAAS_REFUSED = ("read_csv(", "duckdb_extensions(")
PROBES = {
    "server-catalogue": Capability.RELATIONAL_SQL,
    "local-policy-guard": Capability.HYBRID_EXECUTION,
    "remote-saas-isolation": Capability.HYBRID_EXECUTION,
    "json-column": Capability.JSON_DOCUMENTS,
    "rollback-and-commit": Capability.TRANSACTIONS,
    "grouped-aggregate": Capability.COLUMNAR_ANALYTICS,
    "local-remote-join": Capability.HYBRID_EXECUTION,
    "double-arrays": Capability.VECTOR_STORAGE,
    "array-cosine": Capability.VECTOR_SIMILARITY,
}
"""Every probe ``discover`` runs, in order, and the capability it verifies."""


class PermissionException(Exception):
    """Mirrors duckdb.PermissionException: the engine keeps the class name only."""


class Session:
    """One cursor on the shared database; ``saas`` refuses what SaaS mode refuses."""

    def __init__(self, service: Service, *, saas: bool) -> None:
        self._service = service
        self._cursor = service.database.cursor()
        self._saas = saas
        self._cursor.execute(f"USE {DATABASE}")
        self._cursor.execute("CREATE TEMP MACRO md_version() AS 'v-example'")

    def _admit(self, sql: str) -> None:
        self._service.statements.append(sql)
        if self._saas and any(marker in sql for marker in _SAAS_REFUSED):
            raise PermissionException("refused in SaaS mode")
        refused = [marker for marker in self._service.refused if marker in sql]
        if refused:
            raise PermissionException(f"{refused[0]} refused")

    def execute(self, sql: str, parameters: list[object] | None = None) -> Any:
        self._admit(sql)
        if sql.startswith("EXPLAIN "):
            self._cursor.execute(sql, parameters)  # the statement must still bind
            return self._cursor.execute(
                "SELECT 'physical_plan' AS explain_key, ? AS explain_value", [PLAN]
            )
        return self._cursor.execute(sql, parameters)

    def extract_statements(self, query: str) -> Any:
        return self._cursor.extract_statements(query)

    def register(self, name: str, table: Any) -> None:
        self._cursor.register(name, table)

    def unregister(self, name: str) -> None:
        self._cursor.unregister(name)

    def close(self) -> None:
        self._cursor.close()


class Service:
    """The stand-in: one database, ``example_db`` attached and listed by the catalogue."""

    def __init__(self) -> None:
        self.database = duckdb.connect(":memory:")
        self.statements: list[str] = []
        self.refused: list[str] = []
        self.saas = True
        self.database.execute("ATTACH ':memory:' AS md_information_schema")
        self.database.execute("CREATE TABLE md_information_schema.main.databases (name VARCHAR)")
        self.database.execute(f"ATTACH ':memory:' AS {DATABASE}")
        self.database.execute(
            "INSERT INTO md_information_schema.main.databases VALUES (?)", [DATABASE]
        )

    def engine(self, policy: Policy) -> AnalyticalEngine:
        saas = self.saas and policy is Policy.REMOTE
        return AnalyticalEngine(policy, lambda: Session(self, saas=saas))

    def tables(self) -> list[str]:
        rows = self.database.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_catalog = ? "
            "ORDER BY table_name",
            [DATABASE],
        ).fetchall()
        return [str(row[0]) for row in rows]


@pytest.fixture
def service() -> Iterator[Service]:
    fake = Service()
    yield fake
    fake.database.close()


@pytest.fixture
def engines(service: Service) -> Iterator[tuple[AnalyticalEngine, AnalyticalEngine]]:
    remote, hybrid = service.engine(Policy.REMOTE), service.engine(Policy.HYBRID)
    yield remote, hybrid
    remote.close()
    hybrid.close()


@pytest.fixture(autouse=True)
def profile(monkeypatch: pytest.MonkeyPatch) -> None:
    """The documented MotherDuck profile registered; the registry restored afterwards."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({MOTHERDUCK.provider_id: MOTHERDUCK})


def _described(report: CapabilityReport) -> dict[str, Any]:
    return report.describe()


def _statuses(report: dict[str, Any]) -> dict[str, str]:
    return {item["probe"]: item["status"] for item in report["probes"]}


def test_every_probe_is_verified_and_the_probe_tables_are_dropped(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    report = _described(discover(SETTINGS, *engines))
    assert _statuses(report) == dict.fromkeys(PROBES, "verified")
    assert [item["capability"] for item in report["probes"]] == [
        capability.value for capability in PROBES.values()
    ]
    assert report["provider"] == "motherduck"
    assert report["server"] == {
        "duckdb": f"v{duckdb.__version__}",
        "motherduck_extension": "v-example",
    }
    assert report["capabilities"] == {
        capability.value: {
            "documented": evidence.value,
            "probe": "verified" if capability in PROBES.values() else "skipped",
        }
        for capability, evidence in MOTHERDUCK.capabilities.items()
    }
    assert report["capabilities"]["document-store"] == {
        "documented": "unsupported",
        "probe": "skipped",
    }
    assert set(report["investigations"]) == {"client_lakehouse_extensions", "ducklake", "iceberg"}
    assert "error" not in report["investigations"]["client_lakehouse_extensions"]
    assert service.tables() == []
    assert service.statements[-len(PROBE_TABLES) :] == [
        f'DROP TABLE IF EXISTS "{DATABASE}"."{SCHEMA}"."{name}"' for name in PROBE_TABLES
    ]


@pytest.mark.parametrize(
    ("present", "detail"),
    [
        (True, "the remote policy read a local file"),
        (False, "refused with IOException"),
    ],
)
def test_a_remote_session_outside_saas_mode_fails_the_isolation_probe(
    service: Service,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    present: bool,
    detail: str,
) -> None:
    """A read that succeeds, or fails for any reason but a refusal, is not isolation."""
    monkeypatch.chdir(tmp_path)
    if present:
        (tmp_path / "dpl-saas-mode-probe.csv").write_text("a\n1\n", encoding="utf-8")
    service.saas = False
    report = _described(
        discover(SETTINGS, service.engine(Policy.REMOTE), service.engine(Policy.HYBRID))
    )
    (isolation,) = [item for item in report["probes"] if item["probe"] == "remote-saas-isolation"]
    assert isolation["status"] == "failed"
    assert isolation["detail"] == detail
    assert report["capabilities"]["hybrid-execution"]["probe"] == "failed"
    assert service.tables() == []


def test_a_failed_probe_is_reported_and_the_tables_are_still_dropped(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    service.refused.append("array_cosine_similarity(")
    report = _described(discover(SETTINGS, *engines))
    (similarity,) = [item for item in report["probes"] if item["probe"] == "array-cosine"]
    assert similarity == {
        "capability": "vector-similarity",
        "probe": "array-cosine",
        "status": "failed",
        "detail": "the operation is not permitted under this policy",
        "error_kind": "PermissionException",
        "elapsed_ms": similarity["elapsed_ms"],
    }
    assert report["capabilities"]["vector-similarity"]["probe"] == "failed"
    assert report["capabilities"]["vector-storage"]["probe"] == "verified"
    assert service.tables() == []


def test_without_grouped_aggregates_the_hybrid_join_is_not_probed(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    service.refused.append("GROUP BY grp")
    statuses = _statuses(_described(discover(SETTINGS, *engines)))
    assert statuses["grouped-aggregate"] == "failed"
    assert "local-remote-join" not in statuses
    assert service.tables() == []


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (Policy.REMOTE, Policy.REMOTE),
        (Policy.HYBRID, Policy.REMOTE),
        (Policy.LOCAL, Policy.HYBRID),
        (Policy.HYBRID, Policy.HYBRID),
    ],
)
def test_discover_needs_one_remote_and_one_hybrid_engine(first: Policy, second: Policy) -> None:
    def never() -> Any:
        raise AssertionError("no connection may be opened")

    with pytest.raises(ValueError, match="discover needs one remote and one hybrid engine"):
        discover(SETTINGS, AnalyticalEngine(first, never), AnalyticalEngine(second, never))


def _stored_vectors(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> dict[int, tuple[float, ...]]:
    results = Probes(SETTINGS, *engines).vectors()
    assert [item.status for item in results] == ["verified", "verified"]
    rows = service.database.execute(
        f'SELECT id, embedding FROM "{DATABASE}"."{SCHEMA}"."dpl_probe_vectors"'
    ).fetchall()
    return {int(row[0]): tuple(row[1]) for row in rows}


def test_the_probe_vectors_use_a_neutral_default_seed(
    service: Service, engines: tuple[AnalyticalEngine, AnalyticalEngine]
) -> None:
    assert capabilities.VECTOR_SEED == "dpl-probe"
    expected = vector.synthetic_vectors(64, 8, seed="dpl-probe")
    assert _stored_vectors(service, engines) == dict(enumerate(expected))


def test_a_deployment_sets_the_seed_and_it_is_read_on_every_run(
    service: Service,
    engines: tuple[AnalyticalEngine, AnalyticalEngine],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(capabilities, "VECTOR_SEED", "example-seed")
    expected = vector.synthetic_vectors(64, 8, seed="example-seed")
    assert expected != vector.synthetic_vectors(64, 8, seed="dpl-probe")
    assert _stored_vectors(service, engines) == dict(enumerate(expected))


def _report(*results: ProbeResult) -> CapabilityReport:
    return CapabilityReport(results, {"duckdb": "v-example"}, {})


def test_outcomes_combine_every_probe_of_a_capability() -> None:
    report = _report(
        ProbeResult(Capability.HYBRID_EXECUTION, "a", "verified", "ok"),
        ProbeResult(Capability.HYBRID_EXECUTION, "b", "failed", "x"),
        ProbeResult(Capability.RELATIONAL_SQL, "c", "verified", "ok"),
        ProbeResult(Capability.VECTOR_INDEX, "d", "skipped", "not run"),
    )
    assert report.outcome(Capability.HYBRID_EXECUTION) == "failed"
    assert report.outcome(Capability.RELATIONAL_SQL) == "verified"
    assert report.outcome(Capability.VECTOR_INDEX) == "skipped"
    assert report.outcome(Capability.TRANSACTIONS) == "skipped"
    described = _described(report)["capabilities"]
    # A probed capability the profile does not list is reported, as unknown.
    assert described["vector-index"] == {"documented": "unknown", "probe": "skipped"}


def test_a_report_needs_the_provider_registered(monkeypatch: pytest.MonkeyPatch) -> None:
    """Probes and outcomes need no registry; ``describe`` fails as the lab's lookup does."""
    monkeypatch.setattr(registry, "_registered", {})
    report = _report(ProbeResult(Capability.RELATIONAL_SQL, "server-catalogue", "verified", "ok"))
    assert report.outcome(Capability.RELATIONAL_SQL) == "verified"
    with pytest.raises(KeyError, match=r"Unknown provider 'motherduck'; known: \."):
        report.describe()


def test_a_deployment_s_verified_evidence_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    deployed = replace(
        MOTHERDUCK,
        capabilities={
            **MOTHERDUCK.capabilities,
            Capability.RELATIONAL_SQL: Evidence.VERIFIED,
        },
    )
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({deployed.provider_id: deployed})
    report = _report(ProbeResult(Capability.RELATIONAL_SQL, "server-catalogue", "verified", "ok"))
    described = _described(report)["capabilities"]
    assert described["relational-sql"] == {"documented": "verified", "probe": "verified"}
    assert described["transactions"] == {"documented": "documented", "probe": "skipped"}


def test_probe_tables_are_qualified_and_quoted() -> None:
    def never() -> Any:
        raise AssertionError("no connection may be opened")

    odd = MotherDuckSettings(Secret(TOKEN), 'odd"db', "sch ema", None, {})
    probes = Probes(
        odd, AnalyticalEngine(Policy.REMOTE, never), AnalyticalEngine(Policy.HYBRID, never)
    )
    assert probes.table("dpl_probe_events") == '"odd""db"."sch ema"."dpl_probe_events"'
    assert PROBE_TABLES == (
        "dpl_probe_events",
        "dpl_probe_facts",
        "dpl_probe_vectors",
        "dpl_probe_documents",
    )
