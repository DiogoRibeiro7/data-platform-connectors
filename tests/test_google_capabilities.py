"""BigQuery and Firestore capability probes and quota reports, read with the registry (fakes only).

The probes and the quota figures run through the adapters against the stand-ins in
``gcp_fakes``. ``CapabilityReport.describe()`` and ``assess`` read the provider registry, which is
empty until a deployment registers its providers: the tests register the documented BigQuery and
Firestore profiles, or a deployment's provider built from them, and restore the registry after.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Capability, Evidence, Provider, ProviderStatus
from gcp_fakes import (
    ENVIRON,
    Answer,
    FakeBigQueryClient,
    FakeBigQueryModule,
    FakeFirestoreClient,
    FakeFirestoreModule,
    FakeTransport,
)

from data_platform_connectors.google import capabilities, quota
from data_platform_connectors.google.bigquery import BigQueryAdapter
from data_platform_connectors.google.firestore import FirestoreAdapter
from data_platform_connectors.google.settings import resolve_bigquery, resolve_firestore
from data_platform_connectors.providers import registry
from data_platform_connectors.providers.documented import BIGQUERY, FIRESTORE

NOW = datetime(2026, 12, 6, 21, 0, tzinfo=UTC)


def _register(monkeypatch: pytest.MonkeyPatch, *providers: Provider) -> None:
    """The registry holds ``providers`` only, as a deployment registers them; restored after."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({item.provider_id: item for item in providers})


@pytest.fixture
def documented(monkeypatch: pytest.MonkeyPatch) -> None:
    _register(monkeypatch, BIGQUERY, FIRESTORE)


class World:
    """The stand-ins one report reads, as the lab's command line wires them."""

    def __init__(self, bigquery: FakeBigQueryClient | None = None) -> None:
        self.transport = FakeTransport()
        self.bigquery = bigquery or FakeBigQueryClient()
        self.firestore = FakeFirestoreClient()

    def bq(self) -> BigQueryAdapter:
        return BigQueryAdapter(
            resolve_bigquery(environ=ENVIRON),
            client_factory=lambda settings, adc: self.bigquery,
            module=FakeBigQueryModule(),
        )

    def fs(self) -> FirestoreAdapter:
        return FirestoreAdapter(
            resolve_firestore(environ=ENVIRON),
            client_factory=lambda settings, adc: self.firestore,
            module=FakeFirestoreModule(),
            transport=self.transport,
        )

    def probe(
        self, services: tuple[str, ...] = ("bigquery", "firestore"), *, write_probes: bool = False
    ) -> list[capabilities.ProbeResult]:
        results: list[capabilities.ProbeResult] = []
        if "bigquery" in services:
            results.extend(capabilities.bigquery_probes(self.bq()))
        if "firestore" in services:
            results.extend(capabilities.firestore_probes(self.fs(), write_probes=write_probes))
        return results

    def report(self, *services: str, write_probes: bool = False) -> dict[str, Any]:
        results = self.probe(services or ("bigquery", "firestore"), write_probes=write_probes)
        return capabilities.CapabilityReport(tuple(results)).describe()


def _probe_ready(client: FakeBigQueryClient) -> FakeBigQueryClient:
    client.answers.update(
        {
            "SELECT @n + 1": Answer(rows=((42,),)),
            "SELECT CONCAT(?, '-', ?)": Answer(rows=(("a-b",),)),
            "SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, 1000)) AS x": Answer(
                columns=("x", "square"), rows=tuple((i, i * i) for i in range(1, 1001))
            ),
            "SELECT JSON_VALUE(JSON '{\"a\": {\"b\": 7}}', '$.a.b')": Answer(rows=(("7",),)),
            "SELECT SEARCH('data platform lab', 'platform')": Answer(rows=((True,),)),
            "SELECT COUNT(*) FROM `example-project-1.example_dataset`"
            ".INFORMATION_SCHEMA.TABLES": Answer(bytes_processed=10_485_760),
        }
    )
    return client


# Capability reports (the lab's ``gcp capabilities`` command, without the command line) ------


@pytest.mark.usefixtures("documented")
def test_capabilities_read_only() -> None:
    world = World(bigquery=_probe_ready(FakeBigQueryClient()))
    report = world.report()
    assert report["status"] == "completed" and report["failed_probes"] == []
    statuses = {item["probe"]: item["status"] for item in report["probes"]}
    assert statuses["byte-ceiling"] == "refused"
    assert statuses["sandbox-dml-refused-locally"] == "refused"
    assert statuses["write-read"] == "skipped"
    assert report["capabilities"]["bigquery"]["transactions"] == {
        "documented": "unsupported",
        "probe": "refused",
    }
    assert world.firestore.writes == 0
    assert not any("DELETE" in sql for sql, _ in world.bigquery.queries)


@pytest.mark.usefixtures("documented")
def test_capabilities_with_write_probes_clean_up() -> None:
    world = World()
    report = world.report("firestore", write_probes=True)
    assert report["status"] == "completed", report["failed_probes"]
    assert {item["status"] for item in report["probes"]} == {"verified"}
    assert report["capabilities"]["firestore"]["transactions"]["probe"] == "verified"
    assert all(not documents for documents in world.firestore.store.values())


@pytest.mark.usefixtures("documented")
def test_a_failed_probe_is_reported() -> None:
    report = World().report("bigquery")
    assert report["status"] == "failed"
    assert "parameters" in report["failed_probes"]


def test_a_report_needs_its_providers_registered(monkeypatch: pytest.MonkeyPatch) -> None:
    """The probes and ``outcome`` need no registry; ``describe`` fails as the lab's lookup does."""
    _register(monkeypatch)
    results = tuple(World(bigquery=_probe_ready(FakeBigQueryClient())).probe())
    report = capabilities.CapabilityReport(results)
    assert report.outcome("bigquery", Capability.RELATIONAL_SQL) == "verified"
    assert report.outcome("firestore", Capability.TRANSACTIONS) == "skipped"
    assert report.outcome("firestore", Capability.VECTOR_INDEX) == "not probed"
    with pytest.raises(KeyError, match=r"Unknown provider 'bigquery'; known: \."):
        report.describe()
    _register(monkeypatch, BIGQUERY)
    with pytest.raises(KeyError, match=r"Unknown provider 'firestore'; known: bigquery\."):
        report.describe()
    bigquery_only = capabilities.CapabilityReport(
        tuple(item for item in results if item.service == "bigquery")
    )
    described = bigquery_only.describe()["capabilities"]
    assert isinstance(described, dict) and list(described) == ["bigquery"]


@pytest.mark.usefixtures("documented")
def test_the_documented_profiles_report_documented_evidence() -> None:
    described = capabilities.CapabilityReport(()).describe()
    assert described == {
        "status": "completed",
        "capabilities": {},
        "probes": [],
        "failed_probes": [],
    }
    world = World(bigquery=_probe_ready(FakeBigQueryClient()))
    report = world.report()
    for profile in (BIGQUERY, FIRESTORE):
        assert {
            name: entry["documented"]
            for name, entry in report["capabilities"][profile.provider_id].items()
        } == {
            capability.value: evidence.value
            for capability, evidence in profile.capabilities.items()
        }


def test_a_deployment_s_verified_evidence_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    deployed = replace(
        FIRESTORE,
        capabilities={**FIRESTORE.capabilities, Capability.TRANSACTIONS: Evidence.VERIFIED},
        status=ProviderStatus.OPERATIONAL,
    )
    _register(monkeypatch, BIGQUERY, deployed)
    report = World().report("firestore", write_probes=True)
    assert report["capabilities"]["firestore"]["transactions"] == {
        "documented": "verified",
        "probe": "verified",
    }
    assert report["capabilities"]["firestore"]["change-streams"] == {
        "documented": "documented",
        "probe": "not probed",
    }


# Quota (the lab's ``gcp quota`` command, without the command line) --------------------------


@pytest.mark.usefixtures("documented")
def test_quota_reports_basis_and_unknowns() -> None:
    world = World()
    measured, _ = quota.bigquery_measurements(world.bq(), now=NOW)
    firestore_measured, _ = quota.firestore_measurements(
        world.transport, resolve_firestore(environ=ENVIRON), now=NOW, store=world.fs()
    )
    assessments = [
        item.describe()
        for item in registry.assess([*measured, *firestore_measured])
        if item.provider_id in {"bigquery", "firestore"}
    ]
    by_metric = {(a["provider"], a["metric"]): a for a in assessments}
    assert by_metric[("bigquery", "storage-lifetime")]["basis"] == "lower-bound"
    assert by_metric[("firestore", "storage")]["basis"] == "estimated"
    assert by_metric[("firestore", "document-reads")]["action"] == "unknown"


@pytest.mark.usefixtures("documented")
def test_every_figure_fits_a_documented_quota() -> None:
    """Each measurement names a documented quota in its unit, so ``assess`` accepts it."""
    world = World()
    measured, _ = quota.bigquery_measurements(world.bq(), now=NOW)
    firestore_measured, _ = quota.firestore_measurements(
        world.transport, resolve_firestore(environ=ENVIRON), now=NOW
    )
    figures = [*measured, *firestore_measured]
    assert {(item.provider_id, item.metric) for item in figures} == {
        (profile.provider_id, item.metric)
        for profile in (BIGQUERY, FIRESTORE)
        for item in profile.quotas
    }
    assessed = registry.assess(figures)
    assert sorted(id(item.measurement) for item in assessed) == sorted(map(id, figures))


def test_quota_figures_need_no_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    _register(monkeypatch)
    world = World()
    measured, observed = quota.bigquery_measurements(world.bq(), now=NOW)
    assert [item.metric for item in measured] == ["storage-lifetime", "query-bytes"]
    assert observed == {"tables": 0}
    with pytest.raises(KeyError, match="Unknown provider 'bigquery' in measurements"):
        registry.assess(measured)
