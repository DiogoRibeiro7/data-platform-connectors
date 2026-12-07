"""``gcp``, ``bigquery`` and ``firestore`` commands end to end over fakes (no credentials).

The commands that assess quotas read the provider registry, which is empty until a deployment
registers its providers; every test here runs with the documented BigQuery and Firestore
profiles registered, as the lab registers them.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.config.providers import Basis, Measurement
from data_platform_core.tables import SourceTable
from gcp_fakes import (
    ENVIRON,
    TOKEN,
    Answer,
    FakeBigQueryClient,
    FakeBigQueryModule,
    FakeFirestoreClient,
    FakeFirestoreModule,
    FakeTable,
    FakeTransport,
    SchemaField,
    key_credentials,
    loader_for,
    named_error,
    user_credentials,
)

from data_platform_connectors.cli.google import (
    bigquery_main,
    firestore_main,
    gcp_main,
    quota_gate,
)
from data_platform_connectors.cli.google_runtime import Hooks
from data_platform_connectors.cli.support import Rejected
from data_platform_connectors.document.publication import LEDGER
from data_platform_connectors.providers import registry
from data_platform_connectors.providers.documented import BIGQUERY, FIRESTORE

Main = Callable[..., None]


@pytest.fixture(autouse=True)
def documented(monkeypatch: pytest.MonkeyPatch) -> None:
    """The documented BigQuery and Firestore profiles, registered as a deployment registers its
    providers; the registry is restored afterwards."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({item.provider_id: item for item in (BIGQUERY, FIRESTORE)})


@dataclass
class World:
    """Fakes for one command, with a record of what was touched."""

    credentials: Any = field(default_factory=user_credentials)
    transport: FakeTransport = field(default_factory=FakeTransport)
    bigquery: FakeBigQueryClient = field(default_factory=FakeBigQueryClient)
    firestore: FakeFirestoreClient = field(default_factory=FakeFirestoreClient)
    opened: list[str] = field(default_factory=list)

    def hooks(self) -> Hooks:
        def transport(adc: object) -> FakeTransport:
            self.opened.append("transport")
            return self.transport

        def bigquery(settings: object, adc: object) -> FakeBigQueryClient:
            self.opened.append("bigquery")
            return self.bigquery

        def firestore(settings: object, adc: object) -> FakeFirestoreClient:
            self.opened.append("firestore")
            return self.firestore

        return Hooks(
            loader=loader_for(self.credentials),
            request_factory=object,
            transport_factory=transport,
            bigquery_client=bigquery,
            firestore_client=firestore,
            bigquery_module=FakeBigQueryModule(),
            firestore_module=FakeFirestoreModule(),
        )


def _run(
    main: Main,
    argv: list[str],
    capsys: pytest.CaptureFixture[str],
    world: World | None = None,
    environ: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any], str]:
    active = world or World()
    try:
        main(argv, environ=ENVIRON if environ is None else environ, hooks=active.hooks())
        code = 0
    except SystemExit as exit_:
        code = int(exit_.code or 0)
    out = capsys.readouterr().out
    assert TOKEN not in out
    return code, json.loads(out), out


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


# gcp ------------------------------------------------------------------------------------


def test_check_needs_no_credentials(capsys: pytest.CaptureFixture[str]) -> None:
    world = World(credentials=named_error("DefaultCredentialsError", "no ADC"))
    code, report, _ = _run(gcp_main, ["check"], capsys, world)
    assert code == 0 and report["status"] == "valid"
    assert report["allow_billing_note"] == "application policy, not a Google Cloud spending limit"
    assert report["inactive"]["pubsub"]["status"] == "inactive"
    assert world.opened == []


def test_check_flags_credentials_in_the_env_file_by_name(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.gcp").write_text(
        "GOOGLE_APPLICATION_CREDENTIALS=/home/x/sa-key.json\nGCP_ACCESS_TOKEN=ya29.leak\n",
        encoding="utf-8",
    )
    environ = {**ENVIRON, "DPL_ENV_DIR": str(tmp_path)}
    code, report, out = _run(gcp_main, ["check"], capsys, environ=environ)
    assert code == 4 and report["status"] == "policy-violation"
    assert report["credential_like_names_in_env_file"] == [
        "GCP_ACCESS_TOKEN",
        "GOOGLE_APPLICATION_CREDENTIALS",
    ]
    assert "ya29.leak" not in out and "sa-key.json" not in out


def test_missing_settings_exit_2(capsys: pytest.CaptureFixture[str]) -> None:
    code, report, _ = _run(gcp_main, ["auth"], capsys, environ={})
    assert code == 2 and "GOOGLE_CLOUD_PROJECT" in report["missing"]


def test_auth_reports_identity_and_billing_without_the_token(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code, report, _ = _run(gcp_main, ["auth"], capsys)
    assert code == 0 and report["status"] == "authenticated"
    assert report["authentication"]["credential_kind"] == "user"
    assert report["project_number_matches"] is True and report["billing"] == "disabled"


def test_a_key_file_credential_is_refused_before_any_request(
    capsys: pytest.CaptureFixture[str],
) -> None:
    world = World(credentials=key_credentials())
    code, report, _ = _run(gcp_main, ["health"], capsys, world)
    assert code == 4 and "long-lived keys" in report["error"]
    assert world.opened == []


def test_missing_adc_exits_3_with_guidance(capsys: pytest.CaptureFixture[str]) -> None:
    world = World(credentials=named_error("DefaultCredentialsError", "/home/me/adc.json"))
    code, report, out = _run(gcp_main, ["auth"], capsys, world)
    assert code == 3 and "application-default login" in report["category"]
    assert "/home/me" not in out


def test_health_touches_both_services_within_bounds(capsys: pytest.CaptureFixture[str]) -> None:
    world = World()
    code, report, _ = _run(gcp_main, ["health"], capsys, world)
    assert code == 0 and report["status"] == "healthy"
    assert report["bigquery"]["dataset"]["location"] == "US"
    assert report["firestore"]["database"]["free_tier"] is True
    assert [config.dry_run for _, config in world.bigquery.queries] == [True, False]
    assert world.firestore.reads == 1 and world.firestore.writes == 0


def test_enabled_billing_stops_everything_before_any_service(
    capsys: pytest.CaptureFixture[str],
) -> None:
    for main, argv in (
        (gcp_main, ["health"]),
        (bigquery_main, ["query", "--sql", "SELECT 1"]),
        (firestore_main, ["inspect"]),
    ):
        world = World(transport=FakeTransport(billing_enabled=True))
        code, report, _ = _run(main, argv, capsys, world)
        assert code == 4 and "GCP_ALLOW_BILLING=false" in report["error"]
        assert "bigquery" not in world.opened and "firestore" not in world.opened


def test_unknown_billing_allows_reads_with_a_warning_and_blocks_writes(
    capsys: pytest.CaptureFixture[str],
) -> None:
    world = World(transport=FakeTransport(billing_status=403))
    code, report, _ = _run(gcp_main, ["health", "--service", "firestore"], capsys, world)
    assert code == 0 and report["billing"] == "unknown"
    assert report["warnings"] and report["billing_error"]["reason"] == "IAM_PERMISSION_DENIED"
    world = World(transport=FakeTransport(billing_status=403))
    argv = ["capabilities", "--service", "firestore", "--write-probes"]
    code, report, _ = _run(gcp_main, argv, capsys, world)
    assert code == 4 and "fail closed" in report["error"]
    assert world.firestore.writes == 0 and world.firestore.commits == 0


def test_capabilities_read_only(capsys: pytest.CaptureFixture[str]) -> None:
    world = World(bigquery=_probe_ready(FakeBigQueryClient()))
    code, report, _ = _run(gcp_main, ["capabilities"], capsys, world)
    assert code == 0 and report["status"] == "completed" and report["failed_probes"] == []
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


def test_capabilities_with_write_probes_clean_up(capsys: pytest.CaptureFixture[str]) -> None:
    world = World()
    argv = ["capabilities", "--service", "firestore", "--write-probes"]
    code, report, _ = _run(gcp_main, argv, capsys, world)
    assert code == 0, report["failed_probes"]
    assert {item["status"] for item in report["probes"]} == {"verified"}
    assert report["capabilities"]["firestore"]["transactions"]["probe"] == "verified"
    assert all(not documents for documents in world.firestore.store.values())


def test_a_failed_probe_exits_4_with_the_report(capsys: pytest.CaptureFixture[str]) -> None:
    code, report, _ = _run(gcp_main, ["capabilities", "--service", "bigquery"], capsys)
    assert code == 4 and report["status"] == "failed"
    assert "parameters" in report["failed_probes"]


# bigquery -------------------------------------------------------------------------------


def test_query_binds_parameters_and_bounds_rows(capsys: pytest.CaptureFixture[str]) -> None:
    world = World()
    world.bigquery.answers["SELECT n FROM UNNEST([@a, @b]) AS n"] = Answer(
        columns=("n",), rows=((1,), (2,))
    )
    argv = [
        "query",
        "--sql",
        "SELECT n FROM UNNEST([@a, @b]) AS n",
        "--params",
        '{"a": 1, "b": 2}',
        "--max-rows",
        "1",
    ]
    code, report, _ = _run(bigquery_main, argv, capsys, world)
    assert code == 0 and report["rows"] == [[1]] and report["truncated"] is True
    assert report["job"]["bytes_billed"] == 0 and report["mode"] == "sandbox"


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        (["query", "--sql", "DELETE FROM t WHERE true"], 4),
        (["query", "--sql", "SELECT ?", "--params", "[null]"], 2),
        (["query", "--sql", "SELECT 1", "--max-rows", "0"], 2),
        (["query-plan", "--sql", "UPDATE t SET a = 1 WHERE true"], 4),
    ],
)
def test_refusals_happen_before_any_query(
    argv: list[str], expected: int, capsys: pytest.CaptureFixture[str]
) -> None:
    world = World()
    code, report, _ = _run(bigquery_main, argv, capsys, world)
    assert code == expected and report["status"] == "failed"
    assert world.bigquery.queries == []


def test_query_plan_reports_the_estimate(capsys: pytest.CaptureFixture[str]) -> None:
    world = World()
    world.bigquery.answers["SELECT 2"] = Answer(bytes_processed=4096)
    code, report, _ = _run(bigquery_main, ["query-plan", "--sql", "SELECT 2"], capsys, world)
    assert code == 0 and report["plan"]["estimated_bytes_processed"] == 4096
    assert [config.dry_run for _, config in world.bigquery.queries] == [True]


def test_inspect_lists_tables_and_schemas(capsys: pytest.CaptureFixture[str]) -> None:
    world = World()
    world.bigquery.tables["t"] = FakeTable("t", 2, 64, [SchemaField("id", "INTEGER", "REQUIRED")])
    code, report, _ = _run(bigquery_main, ["inspect", "--schemas"], capsys, world)
    assert code == 0 and report["default_table_expiration_days"] == 60.0
    assert report["tables"][0]["columns"] == [{"name": "id", "type": "INT64", "mode": "REQUIRED"}]
    assert world.bigquery.queries == []


# firestore ------------------------------------------------------------------------------


def test_firestore_query_pages(capsys: pytest.CaptureFixture[str]) -> None:
    world = World()
    world.firestore.store["c"] = {f"d{i}": {"n": i} for i in range(4)}
    argv = ["query", "--collection", "c", "--where", "n", ">=", "1", "--order-by", "n"]
    code, report, _ = _run(firestore_main, [*argv, "--limit", "2"], capsys, world)
    assert code == 0 and [d["data"]["n"] for d in report["documents"]] == [1, 2]
    after = report["next_after"]
    code, report, _ = _run(firestore_main, [*argv, "--limit", "2", "--after", after], capsys, world)
    assert [d["data"]["n"] for d in report["documents"]] == [3]
    assert report["next_after"] is None and world.firestore.writes == 0


def test_firestore_query_rejects_bad_arguments(capsys: pytest.CaptureFixture[str]) -> None:
    for extra in (["--where", "n", "LIKE", "1"], ["--limit", "1001"]):
        world = World()
        code, _, _ = _run(firestore_main, ["query", "--collection", "c", *extra], capsys, world)
        assert code == 2 and world.firestore.reads == 0


def test_firestore_inspect(capsys: pytest.CaptureFixture[str]) -> None:
    world = World()
    world.firestore.store["dpl_publications"] = {"x": {"_id": "x", "collection": "c"}}
    world.firestore.store["c"] = {"a": {"n": 1}, "b": {"n": 2}}
    code, report, _ = _run(firestore_main, ["inspect", "--counts"], capsys, world)
    assert code == 0 and report["metadata"]["type"] == "FIRESTORE_NATIVE"
    assert report["collections"] == [
        {"collection": "c", "documents": 2},
        {"collection": "dpl_publications", "documents": 1},
    ]
    assert report["publications"] == [{"_id": "x", "collection": "c"}]


# publication ----------------------------------------------------------------------------

PINS = ["--dataset", "a.b", "--catalog", "c" * 64, "--parquet", "d" * 64]


@pytest.fixture
def pinned(monkeypatch: pytest.MonkeyPatch) -> SourceTable:
    from data_platform_connectors.cli import google as cli

    source = SourceTable(
        dataset_id="example-dataset.rebenchmark_episodes",
        name="rebenchmark_episodes",
        columns=(("country", "VARCHAR"), ("episode", "VARCHAR"), ("year", "INTEGER")),
        keys=("country", "episode"),
        catalog_sha256="c" * 64,
        parquet_sha256="fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
        rows=(("PRT", "2014 benchmark", 2014), ("PRT", "2024 benchmark", 2024)),
    )
    monkeypatch.setattr(cli, "pinned_source", lambda args, environ, root: (source, 4096))
    return source


@pytest.mark.parametrize("main", [bigquery_main, firestore_main])
def test_publish_plans_need_no_credentials(
    main: Main, pinned: SourceTable, capsys: pytest.CaptureFixture[str]
) -> None:
    world = World(credentials=named_error("DefaultCredentialsError", "no ADC"))
    code, report, _ = _run(main, ["publish", *PINS], capsys, world)
    assert code == 0 and report["status"] == "planned" and world.opened == []


def test_bigquery_publish_apply_and_verify(
    pinned: SourceTable, capsys: pytest.CaptureFixture[str]
) -> None:
    world = World()
    code, report, _ = _run(bigquery_main, ["publish", *PINS, "--apply"], capsys, world)
    assert code == 0 and report["status"] == "published"
    assert report["quota_gate"]["action"] == "ok"
    assert report["table"] == "rebenchmark_episodes__fedcba987654"
    code, report, _ = _run(bigquery_main, ["verify", *PINS], capsys, world)
    assert code == 0 and report["status"] == "verified"
    code, report, _ = _run(bigquery_main, ["publications"], capsys, world)
    assert [item["table_status"] for item in report["publications"]] == ["present"]
    world.bigquery.tables.clear()  # Expired.
    code, report, _ = _run(bigquery_main, ["verify", *PINS], capsys, world)
    assert code == 4 and report["status"] == "expired"
    code, report, _ = _run(bigquery_main, ["publish", *PINS, "--apply"], capsys, world)
    assert code == 4 and "never recreated" in report["error"]
    assert len(world.bigquery.loads) == 1


@pytest.mark.parametrize(
    "transport", [FakeTransport(billing_enabled=True), FakeTransport(billing_status=403)]
)
def test_publication_needs_billing_known_disabled(
    transport: FakeTransport, pinned: SourceTable, capsys: pytest.CaptureFixture[str]
) -> None:
    for main in (bigquery_main, firestore_main):
        world = World(transport=transport)
        code, report, _ = _run(main, ["publish", *PINS, "--apply"], capsys, world)
        assert code == 4 and "billing" in report["error"].lower()
        assert world.bigquery.loads == [] and world.firestore.writes == 0


def test_firestore_publish_apply_records_its_storage_estimate(
    pinned: SourceTable, capsys: pytest.CaptureFixture[str]
) -> None:
    world = World()
    code, report, _ = _run(firestore_main, ["publish", *PINS, "--apply"], capsys, world)
    assert code == 0 and report["status"] == "published"
    assert report["gates"]["contract"] == "passed" and "validator" not in report["gates"]
    storage = next(a for a in report["quota_gate"]["assessments"] if a["metric"] == "storage")
    assert storage["basis"] == "estimated"
    (entry,) = world.firestore.store["dpl_publications"].values()
    assert entry["estimated_storage_bytes"] == report["estimated_storage_bytes"]
    code, report, _ = _run(firestore_main, ["verify", *PINS], capsys, world)
    assert code == 0 and report["status"] == "verified"
    code, report, _ = _run(firestore_main, ["publish", *PINS, "--apply"], capsys, world)
    assert report["status"] == "reused" and report["written"] == 0


def test_firestore_publish_bounds_batches(
    pinned: SourceTable, capsys: pytest.CaptureFixture[str]
) -> None:
    code, _, _ = _run(firestore_main, ["publish", *PINS, "--batch-size", "501"], capsys)
    assert code == 2


def test_quota_reports_basis_and_unknowns(capsys: pytest.CaptureFixture[str]) -> None:
    code, report, _ = _run(gcp_main, ["quota"], capsys)
    assert code == 0 and report["status"] == "measured" and report["unknown_is_never_zero"]
    by_metric = {(a["provider"], a["metric"]): a for a in report["assessments"]}
    assert by_metric[("bigquery", "storage-lifetime")]["basis"] == "lower-bound"
    assert by_metric[("firestore", "storage")]["basis"] == "estimated"
    assert by_metric[("firestore", "document-reads")]["action"] == "unknown"


# quota gate -----------------------------------------------------------------------------


def test_the_gate_fails_closed_on_unknown_required_figures() -> None:
    unknown = [Measurement("firestore", "storage", None, "bytes", "requires billing", "t")]
    with pytest.raises(Rejected, match="could not be measured"):
        quota_gate(unknown, "firestore", essential=False, large=False, required=("storage",))
    full = [Measurement("bigquery", "storage-lifetime", 0.96 * (10 << 30), "bytes", "m", "t")]
    with pytest.raises(Rejected, match="stop-non-essential"):
        quota_gate(full, "bigquery", essential=False, large=False, required=("storage-lifetime",))
    fine = [Measurement("bigquery", "storage-lifetime", 1.0, "bytes", "m", "t", Basis.LOWER_BOUND)]
    report = quota_gate(
        fine, "bigquery", essential=False, large=False, required=("storage-lifetime",)
    )
    assert report["action"] == "ok"
    with pytest.raises(Rejected, match="restrict-large"):
        quota_gate(fine, "bigquery", essential=False, large=True, required=("storage-lifetime",))
    assert LEDGER == "dpl_publications"
