"""BigQuery publication (load job, verification, Firestore ledger, expiry) and quota figures."""

from __future__ import annotations

import io
from datetime import UTC, date, datetime

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Action, Assessment, Basis, Measurement, gate
from data_platform_core.tables import PublicationError, SourceTable
from gcp_fakes import (
    ENVIRON,
    FakeBigQueryClient,
    FakeBigQueryModule,
    FakeFirestoreClient,
    FakeFirestoreModule,
    FakeTransport,
    named_error,
)

from data_platform_connectors.document.publication import LEDGER
from data_platform_connectors.google import quota
from data_platform_connectors.google.bigquery import BigQueryAdapter
from data_platform_connectors.google.firestore import FirestoreAdapter
from data_platform_connectors.google.publication import (
    LEDGER_COLLECTION,
    ExpiredPublicationError,
    TablePlan,
    ledger_entries,
    publish,
    reverify,
)
from data_platform_connectors.google.settings import resolve_bigquery, resolve_firestore
from data_platform_connectors.providers import registry
from data_platform_connectors.providers.documented import BIGQUERY, FIRESTORE

PARQUET = "46017fc300895d866218b54ccb488f940d0ba95d75e8f3baca7da0fa8db9b481"
COLUMNS = (
    ("indicator_id", "VARCHAR"),
    ("date", "INTEGER"),
    ("value", "DOUBLE"),
    ("observed", "DATE"),
    ("final", "BOOLEAN"),
    ("note", "VARCHAR"),
)
ROWS: tuple[tuple[object, ...], ...] = (
    ("NY.GDP", 2020, 1.25, date(2020, 12, 31), True, None),
    ("NY.GDP", 2021, None, date(2021, 12, 31), False, "revised"),
    ("SP.POP", 2020, 10_298_252.0, None, None, "ünïcode"),
)


def _source(rows: tuple[tuple[object, ...], ...] = ROWS) -> SourceTable:
    return SourceTable(
        dataset_id="example-dataset.indicators",
        name="indicators",
        columns=COLUMNS,
        keys=("indicator_id", "date"),
        catalog_sha256="c" * 64,
        parquet_sha256=PARQUET,
        rows=rows,
    )


class World:
    def __init__(self) -> None:
        self.bigquery = FakeBigQueryClient()
        self.firestore = FakeFirestoreClient()
        self.settings = resolve_bigquery(environ=ENVIRON)
        self.store_settings = resolve_firestore(environ=ENVIRON)

    def bq(self) -> BigQueryAdapter:
        return BigQueryAdapter(
            self.settings,
            client_factory=lambda settings, adc: self.bigquery,
            module=FakeBigQueryModule(),
        )

    def fs(self) -> FirestoreAdapter:
        return FirestoreAdapter(
            self.store_settings,
            client_factory=lambda settings, adc: self.firestore,
            module=FakeFirestoreModule(),
        )

    def publish(self, plan: TablePlan) -> object:
        return publish(plan, self.bq(), self.bq(), self.fs(), self.fs(), clock=lambda: "T")


def _plan(world: World, rows: tuple[tuple[object, ...], ...] = ROWS) -> TablePlan:
    return TablePlan.build(_source(rows), world.settings)


# Plan -----------------------------------------------------------------------------------


def test_the_plan_is_deterministic_and_typed() -> None:
    plan = _plan(World())
    assert plan.table == "indicators__46017fc30089"
    assert plan.schema == (
        ("indicator_id", "STRING", "REQUIRED"),
        ("date", "INT64", "REQUIRED"),
        ("value", "FLOAT64", "NULLABLE"),
        ("observed", "DATE", "NULLABLE"),
        ("final", "BOOL", "NULLABLE"),
        ("note", "STRING", "NULLABLE"),
    )
    assert plan.labels == {
        "dpl-dataset": "example-dataset-indicators",
        "dpl-parquet": PARQUET[:12],
    }
    # STRING is 2 + UTF-8 bytes; INT64, FLOAT64 and DATE 8; BOOL 1; NULL nothing.
    strings = 3 * (2 + 6) + (2 + 7) + (2 + len("ünïcode".encode()))
    assert plan.logical_bytes() == strings + 3 * 8 + 2 * 8 + 2 * 8 + 2 * 1
    described = plan.describe()
    assert "never recreated automatically" in str(described["expiry"])
    assert "does not restore" in str(described["storage_note"])


def test_parquet_carries_the_rows_with_explicit_types() -> None:
    import pyarrow.parquet as pq  # type: ignore[import-untyped]

    table = pq.read_table(io.BytesIO(_plan(World()).parquet_bytes()))
    assert [str(field.type) for field in table.schema] == [
        "string",
        "int64",
        "double",
        "date32[day]",
        "bool",
        "string",
    ]
    assert table.column("value").to_pylist() == [1.25, None, 10_298_252.0]


def test_unmapped_types_and_bad_keys_are_refused() -> None:
    world = World()
    with pytest.raises(PublicationError, match="No BigQuery mapping"):
        TablePlan.build(
            SourceTable(
                dataset_id="a.b",
                name="b",
                columns=(("k", "HUGEINT"),),
                keys=("k",),
                catalog_sha256="c" * 64,
                parquet_sha256=PARQUET,
                rows=((1,),),
            ),
            world.settings,
        )
    with pytest.raises(PublicationError, match="duplicate keys"):
        _plan(world, (*ROWS, ROWS[0]))


# Publication ----------------------------------------------------------------------------


def test_publish_loads_once_verifies_and_records_acceptance() -> None:
    world = World()
    plan = _plan(world)
    receipt = world.publish(plan)
    described = receipt.describe()  # type: ignore[attr-defined]
    assert described["status"] == "published"
    assert described["gates"] == {
        "schema": "passed",
        "row-count": "passed",
        "key-uniqueness": "passed",
        "null-counts": "passed",
        "content-sha256": "passed",
        "expiry-recorded": "passed",
        "ledger": "passed",
    }
    ((destination, config),) = world.bigquery.loads
    assert destination.endswith(plan.table)
    assert (config.source_format, config.write_disposition) == ("PARQUET", "WRITE_EMPTY")
    # Only SELECT statements ever reach BigQuery: no DML in the Sandbox.
    assert all(sql.startswith("SELECT") for sql, _ in world.bigquery.queries)
    table = world.bigquery.tables[plan.table]
    assert table.labels["dpl-status"] == "accepted" and PARQUET in str(table.description)
    entry = world.firestore.store[LEDGER_COLLECTION][plan.ledger_id]
    assert entry["expires"] == "2027-02-04T12:00:00+00:00"
    assert entry["content_sha256"] == plan.content_sha256 and entry["load_job_id"] == "load-1"
    assert ledger_entries(world.fs()) == [entry]


def test_a_replay_reuses_and_never_loads_again() -> None:
    world = World()
    plan = _plan(world)
    world.publish(plan)
    again = world.publish(plan)
    assert again.describe()["status"] == "reused"  # type: ignore[attr-defined]
    assert len(world.bigquery.loads) == 1


def test_an_unaccepted_table_is_recovered_without_loading() -> None:
    world = World()
    plan = _plan(world)
    world.bq().load_parquet(plan.table, plan.parquet_bytes(), plan.schema, labels=plan.labels)
    receipt = world.publish(plan)
    assert receipt.describe()["status"] == "recovered"  # type: ignore[attr-defined]
    assert len(world.bigquery.loads) == 1


def test_expired_tables_are_reported_and_never_recreated() -> None:
    world = World()
    plan = _plan(world)
    world.publish(plan)
    del world.bigquery.tables[plan.table]  # The Sandbox expired it.
    with pytest.raises(ExpiredPublicationError, match="never recreated automatically"):
        world.publish(plan)
    assert len(world.bigquery.loads) == 1
    report = reverify(plan, world.bq(), world.fs())
    assert report["status"] == "expired" and report["expires"] == "2027-02-04T12:00:00+00:00"


def test_content_drift_fails_verification_and_records_nothing() -> None:
    world = World()
    plan = _plan(world)
    world.bq().load_parquet(plan.table, plan.parquet_bytes(), plan.schema, labels=plan.labels)
    table = world.bigquery.tables[plan.table]
    table.rows[0] = ("NY.GDP", 2020, 1.2500001, date(2020, 12, 31), True, None)
    with pytest.raises(PublicationError, match="Content"):
        world.publish(plan)
    assert LEDGER_COLLECTION not in world.firestore.store


def test_null_count_drift_is_caught() -> None:
    world = World()
    plan = _plan(world)
    world.bq().load_parquet(plan.table, plan.parquet_bytes(), plan.schema, labels=plan.labels)
    world.bigquery.tables[plan.table].rows[2] = (
        "SP.POP",
        2020,
        10_298_252.0,
        date(2020, 1, 1),
        None,
        "ünïcode",
    )
    with pytest.raises(PublicationError, match="NULL counts"):
        world.publish(plan)


def test_a_conflicting_ledger_entry_is_refused() -> None:
    world = World()
    plan = _plan(world)
    world.fs().create(LEDGER_COLLECTION, plan.ledger_id, {"content_sha256": "x", "table": "t"})
    with pytest.raises(PublicationError, match="different content"):
        world.publish(plan)
    assert world.bigquery.loads == []


def test_reverify_an_accepted_table() -> None:
    world = World()
    plan = _plan(world)
    with pytest.raises(PublicationError, match="No accepted"):
        reverify(plan, world.bq(), world.fs())
    world.publish(plan)
    report = reverify(plan, world.bq(), world.fs())
    assert report["status"] == "verified" and report["rows"] == 3


# Quota ----------------------------------------------------------------------------------

NOW = datetime(2026, 12, 6, 21, 0, tzinfo=UTC)


def test_pacific_midnight_follows_daylight_saving() -> None:
    assert quota.pacific_midnight(NOW) == datetime(2026, 12, 6, 8, 0, tzinfo=UTC)  # PST
    summer = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)
    assert quota.pacific_midnight(summer) == datetime(2026, 7, 1, 7, 0, tzinfo=UTC)  # PDT
    assert quota.month_start(NOW) == datetime(2026, 12, 1, tzinfo=UTC)


def test_bigquery_figures_are_lower_bounds_or_unknown() -> None:
    world = World()
    world.publish(_plan(world))
    measured, observed = quota.bigquery_measurements(world.bq(), now=NOW)
    by_metric = {item.metric: item for item in measured}
    assert by_metric["storage-lifetime"].value == 30.0
    assert by_metric["storage-lifetime"].basis is Basis.LOWER_BOUND
    assert by_metric["query-bytes"].value == 10_485_760.0  # One verification aggregate.
    assert observed == {"tables": 1}
    world.bigquery.list_jobs_error = named_error("Forbidden", "no", code=403)
    measured, _ = quota.bigquery_measurements(world.bq(), now=NOW)
    query_bytes = next(item for item in measured if item.metric == "query-bytes")
    assert query_bytes.value is None and query_bytes.method == "permission denied"


def test_monitoring_without_billing_is_unknown_and_storage_is_estimated() -> None:
    world = World()
    transport = FakeTransport()
    measured, observed = quota.firestore_measurements(transport, world.store_settings, now=NOW)
    assert {item.metric: item.value for item in measured} == {
        "document-reads": None,
        "document-writes": None,
        "document-deletes": None,
        "storage": None,
        "outbound-transfer": None,
    }
    assert "requires billing" in next(m.method for m in measured if m.metric == "storage")
    assert observed == {"daily_reset": "2026-12-06T08:00:00Z"}
    world.fs().ledger_insert({"_id": "a@b", "estimated_storage_bytes": 1000})
    measured, _ = quota.firestore_measurements(
        transport, world.store_settings, now=NOW, store=world.fs()
    )
    storage = next(item for item in measured if item.metric == "storage")
    assert storage.basis is Basis.ESTIMATED and storage.value is not None
    assert storage.value > 1000 and "1 publication(s)" in storage.method


def test_monitoring_figures_when_readable() -> None:
    series: list[dict[str, object]] = [
        {
            "resource": {"labels": {"database_id": "(default)"}},
            "points": [{"value": {"int64Value": "7"}}, {"value": {"int64Value": "5"}}],
        },
        {
            "resource": {"labels": {"database_id": "other"}},
            "points": [{"value": {"int64Value": "99"}}],
        },
    ]
    transport = FakeTransport(
        monitoring={
            quota.METRICS["document-reads"]: series,
            quota.STORAGE_METRIC: [
                {
                    "resource": {"labels": {"database_id": "(default)"}},
                    "points": [{"value": {"int64Value": "4096"}}, {"value": {"int64Value": "1"}}],
                }
            ],
        }
    )
    measured, _ = quota.firestore_measurements(
        transport, resolve_firestore(environ=ENVIRON), now=NOW
    )
    by_metric = {item.metric: item for item in measured}
    assert by_metric["document-reads"].value == 12.0
    assert by_metric["document-writes"].value == 0.0
    assert by_metric["storage"].value == 4096.0  # The latest sample comes first.
    assert by_metric["storage"].basis is Basis.LOWER_BOUND


def test_projection_never_invents_a_measurement() -> None:
    measured = [
        Measurement("bigquery", "storage-lifetime", 100.0, "bytes", "m", "t", Basis.LOWER_BOUND),
        Measurement("bigquery", "query-bytes", None, "bytes", "unknown", "t"),
    ]
    projected = quota.projected(measured, "bigquery", "storage-lifetime", 50.0, "plan")
    assert projected[0].value == 150.0 and projected[0].basis is Basis.LOWER_BOUND
    assert quota.projected(measured, "bigquery", "query-bytes", 5.0, "x")[1].value is None


@pytest.fixture
def documented(monkeypatch: pytest.MonkeyPatch) -> None:
    """The documented BigQuery and Firestore profiles, registered as a deployment registers its
    providers; the registry is restored afterwards."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({item.provider_id: item for item in (BIGQUERY, FIRESTORE)})


def _assessed(measurements: list[Measurement], provider: str) -> list[Assessment]:
    return [item for item in registry.assess(measurements) if item.provider_id == provider]


@pytest.mark.usefixtures("documented")
def test_the_documented_quotas_gate_the_figures() -> None:
    """What the lab's quota gate decides from; the gate itself is the lab's command line."""
    unknown = [Measurement("firestore", "storage", None, "bytes", "requires billing", "t")]
    assessed = _assessed(unknown, "firestore")
    storage = next(item for item in assessed if item.quota.metric == "storage")
    assert storage.ratio is None and storage.action is Action.UNKNOWN  # The lab fails closed.
    full = [Measurement("bigquery", "storage-lifetime", 0.96 * (10 << 30), "bytes", "m", "t")]
    stopped = gate(_assessed(full, "bigquery"), essential=False, large=False)
    assert stopped is Action.STOP_NON_ESSENTIAL
    assert gate(_assessed(full, "bigquery"), essential=True, large=False) is Action.OK
    fine = [Measurement("bigquery", "storage-lifetime", 1.0, "bytes", "m", "t", Basis.LOWER_BOUND)]
    assert gate(_assessed(fine, "bigquery"), essential=False, large=False) is Action.OK
    assert gate(_assessed(fine, "bigquery"), essential=False, large=True) is Action.RESTRICT_LARGE
    assert LEDGER == "dpl_publications"
