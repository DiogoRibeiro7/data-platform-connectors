"""BigQuery adapter: Sandbox refusals, dry runs, the byte ceiling and metadata (fakes only)."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest
from gcp_fakes import (
    ENVIRON,
    Answer,
    FakeBigQueryClient,
    FakeBigQueryModule,
    FakeTable,
    SchemaField,
    named_error,
)

from data_platform_connectors.google.bigquery import (
    MAX_ROWS,
    BigQueryAdapter,
    QueryRefusedError,
    SandboxRestrictionError,
    _parameter_type,
    table_name,
)
from data_platform_connectors.google.errors import GcpError, GcpPolicyError
from data_platform_connectors.google.settings import BigQuerySettings, resolve_bigquery


def _settings(**overrides: str) -> BigQuerySettings:
    return resolve_bigquery(environ={**ENVIRON, **overrides})


def _adapter(
    client: FakeBigQueryClient | None = None, **overrides: str
) -> tuple[BigQueryAdapter, FakeBigQueryClient]:
    fake = client or FakeBigQueryClient()
    adapter = BigQueryAdapter(
        _settings(**overrides),
        client_factory=lambda settings, adc: fake,
        module=FakeBigQueryModule(),
    )
    return adapter, fake


@pytest.mark.parametrize(
    "sql",
    [
        "DELETE FROM t WHERE true",
        "insert into t values (1)",
        "  -- comment\nUPDATE t SET a = 1 WHERE true",
        "/* leading */ MERGE t USING s ON false WHEN NOT MATCHED THEN INSERT ROW",
        "TRUNCATE TABLE t",
        "BEGIN TRANSACTION",
        "EXPORT DATA OPTIONS(uri='gs://b/*') AS SELECT 1",
        "LOAD DATA INTO t FROM FILES(uris=['gs://b/x'])",
    ],
)
def test_sandbox_statements_are_refused_before_any_request(sql: str) -> None:
    adapter, client = _adapter()
    with pytest.raises(SandboxRestrictionError, match="refused before execution"):
        adapter.query(sql)
    assert client.queries == []


def test_dry_run_statement_types_the_sandbox_refuses_are_caught() -> None:
    adapter, client = _adapter()
    client.answers["WITH x AS (SELECT 1) DELETE FROM t WHERE true"] = Answer(
        statement_type="DELETE"
    )
    with pytest.raises(SandboxRestrictionError):
        adapter.query("WITH x AS (SELECT 1) DELETE FROM t WHERE true")
    assert len(client.queries) == 1 and client.queries[0][1].dry_run


def test_read_only_queries_refuse_other_statement_types() -> None:
    adapter, client = _adapter()
    client.answers["CREATE TEMP FUNCTION f() AS (1)"] = Answer(statement_type="CREATE_FUNCTION")
    with pytest.raises(QueryRefusedError, match="SELECT only"):
        adapter.query("CREATE TEMP FUNCTION f() AS (1)")
    assert [config.dry_run for _, config in client.queries] == [True]


def test_estimates_above_the_ceiling_never_run() -> None:
    adapter, client = _adapter()
    client.answers["SELECT big"] = Answer(bytes_processed=10_485_761)
    with pytest.raises(QueryRefusedError, match="above the ceiling of 10485760"):
        adapter.query("SELECT big")
    assert [config.dry_run for _, config in client.queries] == [True]


def test_every_real_job_carries_the_ceiling_and_bound_parameters() -> None:
    adapter, client = _adapter()
    client.answers["SELECT @n"] = Answer(columns=("n",), rows=((7,),))
    result = adapter.query("SELECT @n", {"n": 7}, operation="explore data")
    dry, real = (config for _, config in client.queries)
    assert dry.dry_run and not real.dry_run
    assert real.maximum_bytes_billed == 10_485_760 and real.use_query_cache is False
    assert [(p.name, p.type_, p.value) for p in real.query_parameters] == [("n", "INT64", 7)]
    assert real.labels == {"dpl": "data-platform-lab", "dpl-operation": "explore-data"}
    assert result.rows == ((7,),) and result.columns == ("n",)
    assert result.job.bytes_billed == 0 and result.plan.within_ceiling


def test_a_caller_may_only_lower_the_ceiling() -> None:
    adapter, client = _adapter()
    adapter.query("SELECT 1 AS health_check", max_bytes=1024)
    assert {config.maximum_bytes_billed for _, config in client.queries} == {1024}
    with pytest.raises(ValueError, match="only lower"):
        adapter.query("SELECT 1", max_bytes=10_485_761)


def test_rows_are_bounded_and_truncation_reported() -> None:
    adapter, client = _adapter()
    client.answers["SELECT x"] = Answer(columns=("x",), rows=tuple((i,) for i in range(5)))
    result = adapter.query("SELECT x", max_rows=3)
    assert result.rows == ((0,), (1,), (2,)) and result.truncated
    with pytest.raises(ValueError):
        adapter.query("SELECT x", max_rows=MAX_ROWS + 1)


def test_positional_parameters_are_typed() -> None:
    adapter, client = _adapter()
    adapter.query("SELECT 1 AS health_check", [True, 1.5, "a"])
    parameters = client.queries[-1][1].query_parameters
    assert [(p.name, p.type_) for p in parameters] == [
        (None, "BOOL"),
        (None, "FLOAT64"),
        (None, "STRING"),
    ]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("1.5"), "NUMERIC"),
        (date(2026, 1, 1), "DATE"),
        (datetime(2026, 1, 1), "DATETIME"),
        (datetime(2026, 1, 1, tzinfo=UTC), "TIMESTAMP"),
        (b"x", "BYTES"),
    ],
)
def test_parameter_types(value: object, expected: str) -> None:
    assert _parameter_type(value) == expected


def test_unsupported_parameters_are_refused() -> None:
    with pytest.raises(ValueError, match="Unsupported"):
        _parameter_type([1])


def test_server_failures_are_sanitised() -> None:
    adapter, client = _adapter()
    client.answers["SELECT boom"] = Answer(
        error=named_error(
            "Forbidden",
            "Query exceeded limit for bytes billed: 10485760. 20971520 or higher required.",
            code=400,
            errors=[{"reason": "bytesBilledLimitExceeded"}],
        )
    )
    with pytest.raises(GcpError) as error:
        adapter.query("SELECT boom")
    assert error.value.reason == "bytesBilledLimitExceeded"
    assert "20971520" not in str(error.value)


def test_health_scalar_and_job_status() -> None:
    adapter, _ = _adapter()
    report = adapter.health()
    assert report["status"] == "healthy"
    job = report["job"]
    assert isinstance(job, dict) and job["bytes_billed"] == 0 and job["state"] == "DONE"
    assert adapter.scalar("SELECT 1 AS health_check") == 1
    assert adapter.job("job-2").describe()["duration_ms"] == 250.0


def test_arrow_results() -> None:
    adapter, client = _adapter()
    client.answers["SELECT a, b"] = Answer(columns=("a", "b"), rows=((1, 2), (3, 4)))
    table = adapter.arrow("SELECT a, b")
    assert table.column_names == ["a", "b"] and table.num_rows == 2


def test_dataset_location_mismatch_is_refused() -> None:
    adapter, _ = _adapter(FakeBigQueryClient(location="EU"))
    with pytest.raises(GcpPolicyError, match="ambiguous target"):
        adapter.dataset()
    adapter, _ = _adapter()
    assert adapter.dataset()["default_table_expiration_days"] == 60.0


def test_tables_and_schema_use_metadata_only() -> None:
    adapter, client = _adapter()

    client.tables["b_table"] = FakeTable(
        "b_table",
        3,
        120,
        [SchemaField("id", "integer", "REQUIRED"), SchemaField("v", "STRING")],
        expires=datetime(2027, 2, 4, tzinfo=UTC),
    )
    client.tables["a_table"] = FakeTable("a_table", 0, 0, [])
    listed = adapter.tables()
    assert [item["table"] for item in listed] == ["a_table", "b_table"]
    assert listed[1]["expires"] == "2027-02-04T00:00:00+00:00"
    assert adapter.schema("b_table") == [("id", "INT64", "REQUIRED"), ("v", "STRING", "NULLABLE")]
    assert client.queries == []
    with pytest.raises(ValueError):
        table_name("a.b; DROP")


def test_standard_mode_skips_the_local_sandbox_refusal() -> None:
    adapter, client = _adapter(BIGQUERY_MODE="standard", GCP_ALLOW_BILLING="true")
    client.answers["DELETE FROM t WHERE true"] = Answer(statement_type="DELETE")
    with pytest.raises(QueryRefusedError, match="SELECT only"):
        adapter.query("DELETE FROM t WHERE true")  # Still read-only by default.
    assert len(client.queries) == 1


def test_the_client_is_closed() -> None:
    adapter, client = _adapter()
    with adapter:
        adapter.health()
    assert client.closed
