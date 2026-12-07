"""The MotherDuck CLI against an in-process stand-in for MotherDuck.

One shared in-memory DuckDB database plays the service: ``example_db`` is an attached
in-memory catalogue, ``md_information_schema`` holds the tables the quota and connect
commands read, and ``md_version()`` and ``md_user_info()`` are macros. Remote and hybrid
engines get their own cursor (so their sessions are separate) whose default database is the
target, as with ``md:<database>``. A remote session refuses local file reads, extension
listings and ``md_user_info()`` the way SaaS mode does, and ``EXPLAIN`` returns a plan with
MotherDuck's ``(L)``/``(R)`` operator markers. Every statement is recorded so the tests can
check that no SQL carries the token.

The quota figures, the quota gate and the capability report read the provider registry, which
holds the documented MotherDuck profile here. ``query --parquet-out`` writes through a stand-in
for the verified Parquet exporter a deployment installs. Every name is a neutral example and the
token is fake.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping, Sequence
from datetime import date, datetime
from importlib import import_module
from pathlib import Path
from typing import Any

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_core.tables import PublicationError, SourceTable, canonical_sha256

from data_platform_connectors.analytical.engine import AnalyticalEngine, Policy
from data_platform_connectors.analytical.motherduck.publication import TablePlan
from data_platform_connectors.analytical.motherduck.settings import MotherDuckSettings
from data_platform_connectors.cli import motherduck as cli
from data_platform_connectors.cli import support
from data_platform_connectors.cli.motherduck import install_parquet_exporter, main
from data_platform_connectors.providers import registry
from data_platform_connectors.providers.documented import MOTHERDUCK

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

TOKEN = "dpltestAAAA.dpltestBBBB.dpltestCCCC"  # shaped like a token; not a credential
CATALOG = "b" * 64
PARQUET = "0123456789abcdef" * 4
TABLE = f"sector_year__{PARQUET[:12]}"
PINS = ["--dataset", "example-dataset.sector_year", "--catalog", CATALOG, "--parquet", PARQUET]
_CREATE_DATABASE = re.compile(r'CREATE DATABASE IF NOT EXISTS "(\w+)"')
_SAAS_REFUSED = ("read_csv(", "duckdb_extensions(", "md_user_info(")
PLAN = "\n".join(
    (
        "╭─ Download Source (L) ─────╮",
        "╭─ Hash Join (L) ───────────╮",
        "╭─ Download Sink (R) ───────╮",
        "╭─ Hash Group By (R) ───────╮",
        "╭─ Seq Scan (R) ────────────╮",
    )
)


class PermissionException(Exception):
    """Mirrors duckdb.PermissionException: the engine's sanitiser maps class names."""


class Session:
    """One cursor on the shared database; ``saas`` refuses what SaaS mode refuses."""

    def __init__(self, service: Service, *, saas: bool, database: str | None) -> None:
        self._service = service
        self._cursor = service.database.cursor()
        self._saas = saas
        if database is not None:
            self._cursor.execute(f"USE {database}")
            self._cursor.execute(f"SET search_path = '{database}.main,memory.main'")

    def _admit(self, sql: str) -> None:
        self._service.statements.append(sql)
        if self._saas and any(marker in sql for marker in _SAAS_REFUSED):
            raise PermissionException("refused in SaaS mode")

    def execute(self, sql: str, parameters: list[object] | None = None) -> Any:
        self._admit(sql)
        match = _CREATE_DATABASE.fullmatch(sql)
        if match:
            self._service.create_database(match.group(1))
            return self._cursor.execute("SELECT 1")
        if sql.startswith("EXPLAIN "):
            self._cursor.execute(sql, parameters)  # the statement must still bind
            return self._cursor.execute(
                "SELECT 'physical_plan' AS explain_key, ? AS explain_value", [PLAN]
            )
        return self._cursor.execute(sql, parameters)

    def sql(self, query: str, params: list[object] | None = None) -> Any:
        self._admit(query)
        return self._cursor.sql(query, params=params)

    def extract_statements(self, query: str) -> Any:
        return self._cursor.extract_statements(query)

    def register(self, name: str, table: Any) -> None:
        self._cursor.register(name, table)

    def unregister(self, name: str) -> None:
        self._cursor.unregister(name)

    def close(self) -> None:
        self._service.closed += 1
        self._cursor.close()


class Service:
    def __init__(self, *, database_exists: bool = True) -> None:
        self.database = duckdb.connect(":memory:")
        self.statements: list[str] = []
        self.opened: list[Policy] = []
        self.closed = 0
        self.saas = True
        self.database.execute("ATTACH ':memory:' AS md_information_schema")
        self.database.execute("CREATE MACRO md_version() AS 'v-test'")
        # Session variables are per connection, so the fake account lives in a table.
        self.database.execute("CREATE TABLE md_information_schema.main.fake_plan (plan VARCHAR)")
        self.database.execute("INSERT INTO md_information_schema.main.fake_plan VALUES ('free')")
        self.database.execute(
            "CREATE MACRO md_user_info() AS TABLE SELECT 'u-1' AS user_id, "
            "'example_user' AS username, 'o-1' AS org_id, "
            "'example_user''s Organization' AS org_name, plan AS org_type, "
            "'test-region' AS region FROM md_information_schema.main.fake_plan"
        )
        for ddl in (
            "CREATE TABLE md_information_schema.main.databases (name VARCHAR)",
            "CREATE TABLE md_information_schema.main.storage_info (database_name VARCHAR, "
            "active_bytes BIGINT, historical_bytes BIGINT, retained_for_clone_bytes BIGINT, "
            "failsafe_bytes BIGINT)",
            "CREATE TABLE md_information_schema.main.compute_usage (start_time TIMESTAMPTZ, "
            "uptime_seconds DECIMAL(18,3), duckling_size_multiplier DOUBLE, "
            "duckling_size VARCHAR)",
            "INSERT INTO md_information_schema.main.compute_usage "
            "VALUES (now(), 720, 1.0, 'Pulse')",
            "CREATE TABLE md_information_schema.main.query_history (start_time TIMESTAMPTZ, "
            "execution_time INTERVAL, bytes_uploaded UBIGINT, bytes_downloaded UBIGINT)",
            "INSERT INTO md_information_schema.main.query_history VALUES "
            "(now(), INTERVAL 1500 MILLISECOND, 2048, 512), "
            "(now(), INTERVAL 500 MILLISECOND, 0, 1024)",
        ):
            self.database.execute(ddl)
        if database_exists:
            self.create_database("example_db")

    def create_database(self, name: str) -> None:
        self.database.execute(f"ATTACH ':memory:' AS {name}")
        self.database.execute("INSERT INTO md_information_schema.main.databases VALUES (?)", [name])
        self.database.execute(
            "INSERT INTO md_information_schema.main.storage_info VALUES (?, 12288, 0, 0, 0)",
            [name],
        )

    def set_storage(self, active_bytes: int) -> None:
        self.database.execute(
            "UPDATE md_information_schema.main.storage_info SET active_bytes = ?", [active_bytes]
        )

    def set_plan(self, plan: str) -> None:
        self.database.execute("UPDATE md_information_schema.main.fake_plan SET plan = ?", [plan])

    def engines(
        self,
        settings: MotherDuckSettings | None,
        policy: Policy,
        with_database: bool,
        read_only: bool,
    ) -> AnalyticalEngine:
        self.opened.append(policy)
        if policy is Policy.LOCAL:
            return AnalyticalEngine.local(read_only=read_only)
        assert settings is not None
        assert settings.connection_config()["motherduck_token"] == TOKEN
        saas = self.saas and policy is Policy.REMOTE
        database = settings.database if with_database else None
        return AnalyticalEngine(
            policy, lambda: Session(self, saas=saas, database=database), read_only=read_only
        )

    def rows(self, sql: str) -> list[tuple[Any, ...]]:
        return list(self.database.execute(sql).fetchall())


def _env(tmp_path: Path, **extra: str) -> dict[str, str]:
    values = {
        "MOTHERDUCK_TOKEN": TOKEN,
        "MOTHERDUCK_ORGANIZATION": "example_user",
        "MOTHERDUCK_DATABASE": "example_db",
        "MOTHERDUCK_SCHEMA": "main",
        **extra,
    }
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.motherduck").write_text(
        "".join(f"{key}={value}\n" for key, value in values.items() if value), encoding="utf-8"
    )
    return {"DPL_ENV_DIR": str(tmp_path)}


def _source() -> SourceTable:
    return SourceTable(
        dataset_id="example-dataset.sector_year",
        name="sector_year",
        columns=(
            ("geo", "VARCHAR"),
            ("sector", "VARCHAR"),
            ("year", "SMALLINT"),
            ("value", "DOUBLE"),
            ("flagged", "BOOLEAN"),
            ("observed", "DATE"),
            ("loaded_at", "TIMESTAMP"),
        ),
        keys=("geo", "sector", "year"),
        catalog_sha256=CATALOG,
        parquet_sha256=PARQUET,
        rows=(
            ("PT", "A", 2020, 1.5, True, date(2020, 12, 31), datetime(2026, 1, 2, 3, 4, 5)),
            ("PT", "A", 2021, None, False, date(2021, 12, 31), datetime(2026, 1, 2, 3, 4, 5)),
            ("PT", "B", 2020, -0.25, None, None, datetime(2026, 1, 2, 3, 4, 6)),
            ("ES", "A", 2020, 1e-9, True, date(2020, 6, 30), None),
            ("ES", "B", 2021, 12345.678, False, date(2021, 1, 1), datetime(2026, 1, 3)),
        ),
    )


@pytest.fixture
def service() -> Iterator[Service]:
    fake = Service()
    yield fake
    fake.database.close()


@pytest.fixture
def pinned(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "pinned_source", lambda args, environ, root: (_source(), 4096))


@pytest.fixture(autouse=True)
def profile(monkeypatch: pytest.MonkeyPatch) -> None:
    """The documented MotherDuck profile registered; the registry restored afterwards."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    registry.install_providers({MOTHERDUCK.provider_id: MOTHERDUCK})


class _Export:
    """What the stand-in exporter reports, in the shape of a verified Parquet export."""

    def __init__(self, path: Path, rows: int, columns: tuple[str, ...], content: str) -> None:
        self.path, self.rows, self.columns, self.content = path, rows, columns, content

    def describe(self) -> dict[str, object]:
        return {
            "path": str(self.path),
            "rows": self.rows,
            "columns": list(self.columns),
            "content_sha256": self.content,
            "verified": True,
        }


@pytest.fixture
def exporter() -> Iterator[None]:
    """A Parquet exporter like the one a deployment installs; the previous one is put back.

    It never overwrites a file, and reports the canonical content of the file it read back.
    """

    def export(
        engine: AnalyticalEngine, sql: str, parameters: Sequence[object], path: Path
    ) -> _Export:
        if path.exists():
            raise PublicationError("The Parquet target already exists; it is never overwritten.")
        parquet = import_module("pyarrow.parquet")
        path.parent.mkdir(parents=True, exist_ok=True)
        parquet.write_table(engine.arrow(sql, parameters), path)
        table = parquet.read_table(path)
        columns = tuple(table.column_names)
        rows = [tuple(row[name] for name in columns) for row in table.to_pylist()]
        return _Export(path, table.num_rows, columns, canonical_sha256(columns, rows))

    previous = install_parquet_exporter(export)
    try:
        yield
    finally:
        install_parquet_exporter(previous)


def _run(
    capsys: pytest.CaptureFixture[str],
    argv: list[str],
    environ: dict[str, str],
    service: Service | None = None,
    *,
    exit_code: int | None = None,
) -> dict[str, Any]:
    def refuse(*_: object) -> AnalyticalEngine:
        raise AssertionError("no connection may be opened")

    engines = service.engines if service is not None else refuse
    if exit_code is None:
        main(argv, environ=environ, engines=engines)
    else:
        with pytest.raises(SystemExit) as exit_info:
            main(argv, environ=environ, engines=engines)
        assert exit_info.value.code == exit_code
    output = capsys.readouterr().out
    assert TOKEN not in output
    if service is not None:
        assert not any(TOKEN in statement for statement in service.statements)
    return dict(json.loads(output))


def test_check_validates_without_connecting(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    report = _run(capsys, ["check"], _env(tmp_path))
    assert report["status"] == "valid" and report["token"] == "***"


def test_a_missing_token_never_opens_a_connection(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for command in (["check"], ["connect"], ["quota"], ["capabilities"]):
        report = _run(capsys, command, _env(tmp_path, MOTHERDUCK_TOKEN=""), exit_code=2)
        assert report["missing"] == ["MOTHERDUCK_TOKEN"]


def test_connect_reports_versions_in_saas_mode(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service
) -> None:
    report = _run(capsys, ["connect"], _env(tmp_path), service)
    assert report["status"] == "connected" and report["motherduck_extension"] == "v-test"
    assert (report["database_existed"], report["database_created"]) == (True, False)
    assert report["account"] == {
        "organization_match": "user-name",
        "plan": "free",
        "plan_is_lite": True,
        "region": "test-region",
    }
    assert report["databases"] == ["example_db"] and report["warnings"] == []
    assert "org_id" not in json.dumps(report) and "u-1" not in json.dumps(report)
    # SaaS mode refuses md_user_info(), so the account is read through a hybrid session.
    assert service.opened == [Policy.REMOTE, Policy.HYBRID] and service.closed == 2


def test_connect_creates_a_missing_database_only_when_asked(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    service = Service(database_exists=False)
    report = _run(capsys, ["connect"], _env(tmp_path), service, exit_code=4)
    assert "--create-database" in str(report["error"])
    assert service.rows("SELECT count(*) FROM md_information_schema.main.databases") == [(0,)]
    report = _run(capsys, ["connect", "--create-database"], _env(tmp_path), service)
    assert (report["database_existed"], report["database_created"]) == (False, True)
    report = _run(capsys, ["connect", "--create-database"], _env(tmp_path), service)
    assert (report["database_existed"], report["database_created"]) == (True, False)


def test_capabilities_are_verified_and_probe_tables_dropped(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service
) -> None:
    report = _run(capsys, ["capabilities"], _env(tmp_path), service)
    assert {item["probe"]: item["status"] for item in report["probes"]} == {
        "server-catalogue": "verified",
        "local-policy-guard": "verified",
        "remote-saas-isolation": "verified",
        "json-column": "verified",
        "rollback-and-commit": "verified",
        "grouped-aggregate": "verified",
        "local-remote-join": "verified",
        "double-arrays": "verified",
        "array-cosine": "verified",
    }
    assert report["capabilities"]["document-store"] == {
        "documented": "unsupported",
        "probe": "skipped",
    }
    assert set(report["investigations"]) == {"client_lakehouse_extensions", "ducklake", "iceberg"}
    assert "error" not in report["investigations"]["client_lakehouse_extensions"]
    assert service.opened == [Policy.REMOTE, Policy.HYBRID]
    assert service.rows(
        "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE 'dpl_probe_%'"
    ) == [(0,)]


def test_a_remote_session_that_reads_local_files_fails_the_isolation_probe(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service
) -> None:
    service.saas = False
    report = _run(capsys, ["capabilities"], _env(tmp_path), service)
    (isolation,) = [item for item in report["probes"] if item["probe"] == "remote-saas-isolation"]
    assert isolation["status"] == "failed"
    assert report["capabilities"]["hybrid-execution"]["probe"] == "failed"


def test_quota_reports_each_figure_with_its_basis(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service
) -> None:
    report = _run(capsys, ["quota"], _env(tmp_path), service)
    by_metric = {item["metric"]: item for item in report["assessments"]}
    assert set(by_metric) == {"storage", "compute", "users", "service-accounts"}
    assert by_metric["storage"]["basis"] == "lower-bound"
    assert by_metric["compute"]["basis"] == "estimated"
    assert by_metric["users"]["action"] == "unknown"
    observations = report["observations"]
    assert observations["duckling_sizes_this_month"] == ["Pulse"]
    assert observations["query_activity"] == {
        "status": "observed",
        "queries": 2,
        "execution_seconds": 2.0,
        "bytes_uploaded": 2048,
        "bytes_downloaded": 1536,
        "basis": "query_history: wall-clock time and client transfer, not metered compute",
    }
    assert observations["account"]["plan_is_lite"] is True
    assert observations["token_expiry"] == {"status": "unknown", "expires_at": None}


def test_publish_previews_without_connecting(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], pinned: None
) -> None:
    report = _run(capsys, ["publish", *PINS], _env(tmp_path))
    assert report["status"] == "preview"
    assert report["plan"]["table"] == TABLE and report["plan"]["rows"] == 5
    # The token is not needed for a preview (CI plans without it) ...
    token_free = _run(capsys, ["publish", *PINS], _env(tmp_path, MOTHERDUCK_TOKEN=""))
    assert token_free["plan"] == report["plan"]
    # ... but the target is, and a publication still needs the token.
    _run(capsys, ["publish", *PINS], _env(tmp_path, MOTHERDUCK_DATABASE="my_db"), exit_code=2)
    _run(capsys, ["publish", *PINS, "--apply"], _env(tmp_path, MOTHERDUCK_TOKEN=""), exit_code=2)


def test_publish_reconcile_reuse_and_compare(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service, pinned: None
) -> None:
    environ = _env(tmp_path)
    receipt_path = tmp_path / "receipt.json"
    receipt = _run(
        capsys, ["publish", *PINS, "--apply", "--receipt", str(receipt_path)], environ, service
    )
    assert receipt["status"] == "published" and receipt["table"] == TABLE
    assert receipt["gates"] == {
        "schema": "passed",
        "row-count": "passed",
        "key-uniqueness": "passed",
        "column-profile": "passed",
        "content-sha256": "passed",
        "ledger": "passed",
    }
    assert receipt["quota_gate"]["action"] == "ok"
    assert json.loads(receipt_path.read_text(encoding="utf-8"))["status"] == "published"
    assert service.opened == [Policy.REMOTE, Policy.HYBRID]

    replay = _run(capsys, ["publish", *PINS, "--apply"], environ, service)
    assert replay["status"] == "reused"
    reconciled = _run(capsys, ["reconcile", *PINS], environ, service)
    assert reconciled["status"] == "reconciled" and reconciled["rows"] == 5

    inspected = _run(capsys, ["inspect"], environ, service)
    assert [table["table_name"] for table in inspected["tables"]] == [
        "dpl_publications",
        TABLE,
    ]
    (publication,) = inspected["publications"]
    assert publication["table_name"] == TABLE and publication["row_count"] == 5
    assert set(publication) == {
        "dataset_id",
        "parquet_sha256",
        "content_sha256",
        "table_name",
        "row_count",
        "accepted_at",
    }

    service.opened.clear()
    compared = _run(capsys, ["compare", *PINS], environ, service)
    assert compared["status"] == "compared" and compared["results_match"] is True
    assert compared["groups"] == 2
    assert compared["policies"]["hybrid"]["matched_rows"] == 5
    assert service.opened == [Policy.REMOTE, Policy.LOCAL, Policy.HYBRID]


def test_an_interrupted_publication_is_recovered(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service, pinned: None
) -> None:
    environ = _env(tmp_path)
    _run(capsys, ["publish", *PINS, "--apply"], environ, service)
    service.database.execute('DELETE FROM example_db.main."dpl_publications"')
    assert _run(capsys, ["reconcile", *PINS], environ, service, exit_code=4)["error"].startswith(
        "No accepted publication"
    )
    recovered = _run(capsys, ["publish", *PINS, "--apply"], environ, service)
    assert recovered["status"] == "recovered"


@pytest.mark.parametrize(
    "tamper",
    [
        "UPDATE example_db.main.{table} SET value = value + 1 WHERE geo = 'PT'",
        "UPDATE example_db.main.{table} SET observed = NULL WHERE geo = 'ES'",
        "UPDATE example_db.main.{table} SET loaded_at = NULL WHERE year = 2020",
        "DELETE FROM example_db.main.{table} WHERE sector = 'B'",
    ],
)
def test_reconcile_rejects_changed_content(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    service: Service,
    pinned: None,
    tamper: str,
) -> None:
    environ = _env(tmp_path)
    _run(capsys, ["publish", *PINS, "--apply"], environ, service)
    service.database.execute(tamper.format(table=f'"{TABLE}"'))
    report = _run(capsys, ["reconcile", *PINS], environ, service, exit_code=4)
    assert report["status"] == "failed"


def test_the_quota_gate_stops_publication_near_the_storage_grant(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service, pinned: None
) -> None:
    service.set_storage(int(9.7 * 1024**3))
    report = _run(capsys, ["publish", *PINS, "--apply"], _env(tmp_path), service, exit_code=4)
    assert "Quota gate" in str(report["error"])
    assert service.rows(
        "SELECT count(*) FROM information_schema.tables WHERE table_catalog = 'example_db'"
    ) == [(0,)]


def test_compare_needs_an_accepted_table(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service, pinned: None
) -> None:
    report = _run(capsys, ["compare", *PINS], _env(tmp_path), service, exit_code=4)
    assert "Publish and accept" in str(report["error"])
    assert Policy.LOCAL not in service.opened


def test_database_errors_are_sanitised(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service
) -> None:
    service.database.execute("DROP TABLE md_information_schema.main.databases")
    report = _run(capsys, ["connect"], _env(tmp_path), service, exit_code=3)
    assert report["policy"] == "remote" and report["kind"] == "CatalogException"
    assert "databases" not in str(report["error"])


def test_a_token_for_another_account_is_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service
) -> None:
    report = _run(
        capsys,
        ["connect"],
        _env(tmp_path, MOTHERDUCK_ORGANIZATION="someone_else"),
        service,
        exit_code=4,
    )
    assert "MOTHERDUCK_ORGANIZATION" in str(report["error"])


def test_hosted_writes_need_the_lite_plan(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service, pinned: None
) -> None:
    environ = _env(tmp_path)
    service.set_plan("lite")
    assert _run(capsys, ["connect"], environ, service)["account"]["plan_is_lite"] is True
    service.set_plan("business")
    report = _run(capsys, ["connect"], environ, service)
    assert report["account"]["plan_is_lite"] is False and len(report["warnings"]) == 1
    for command in (["capabilities"], ["publish", *PINS, "--apply"]):
        report = _run(capsys, command, environ, service, exit_code=4)
        assert "not Lite" in str(report["error"])
    assert service.rows(
        "SELECT count(*) FROM information_schema.tables WHERE table_catalog = 'example_db'"
    ) == [(0,)]


def test_local_queries_need_no_token_and_never_reach_motherduck(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], pinned: None
) -> None:
    environ = _env(tmp_path, MOTHERDUCK_TOKEN="")
    report = _run(
        capsys,
        ["query", "--sql", "SELECT i FROM range(10) t(i) WHERE i >= ?", "--params", "[7]"],
        environ,
        Service(),
    )
    assert report["policy"] == "local" and report["rows"] == [[7], [8], [9]]
    report = _run(
        capsys,
        ["query", *PINS, "--sql", "SELECT geo, count(*) FROM source GROUP BY 1 ORDER BY 1"],
        environ,
        Service(),
    )
    assert report["rows"] == [["ES", 2], ["PT", 3]] and report["source"]["rows"] == 5
    report = _run(
        capsys,
        ["query", "--sql", "SELECT * FROM 'md:example_db'"],
        environ,
        Service(),
        exit_code=3,
    )
    assert report["policy"] == "local"


def test_queries_are_read_only_bounded_and_explained(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service, pinned: None
) -> None:
    environ = _env(tmp_path)
    _run(capsys, ["publish", *PINS, "--apply"], environ, service)
    report = _run(
        capsys,
        [
            "query",
            "--policy",
            "remote",
            "--accepted",
            "example-dataset.sector_year",
            "--sql",
            "SELECT geo, sector, year FROM {accepted} ORDER BY 1, 2, 3",
            "--max-rows",
            "2",
            "--explain",
        ],
        environ,
        service,
    )
    assert report["accepted"]["table"] == TABLE
    assert report["rows"] == [["ES", "A", 2020], ["ES", "B", 2021]] and report["truncated"] is True
    assert report["execution"]["basis"] == "plan-markers"
    joined = _run(
        capsys,
        [
            "query",
            "--policy",
            "hybrid",
            *PINS,
            "--accepted",
            "example-dataset.sector_year",
            "--sql",
            "SELECT count(*) FROM source s JOIN {accepted} r USING (geo, sector, year)",
        ],
        environ,
        service,
    )
    assert joined["rows"] == [[5]]
    refusals = [
        (["--policy", "remote", "--sql", f'DELETE FROM example_db.main."{TABLE}"'], 3),
        (["--policy", "remote", *PINS, "--sql", "SELECT 1"], 4),
        (["--policy", "local", "--accepted", "x", "--sql", "SELECT 1"], 4),
        (
            [
                "--policy",
                "remote",
                "--accepted",
                "unknown.dataset",
                "--sql",
                "SELECT * FROM {accepted}",
            ],
            4,
        ),
        (["--sql", "SELECT ?", "--params", '{"a": 1}'], 4),
        (["--sql", "SELECT 1", "--max-rows", "0"], 4),
        (["--dataset", "example-dataset.sector_year", "--sql", "SELECT 1"], 4),
    ]
    for arguments, code in refusals:
        _run(capsys, ["query", *arguments], environ, service, exit_code=code)
    assert service.rows(f'SELECT count(*) FROM example_db.main."{TABLE}"') == [(5,)]


def test_query_results_become_verified_parquet(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    service: Service,
    pinned: None,
    exporter: None,
) -> None:
    environ = _env(tmp_path)
    _run(capsys, ["publish", *PINS, "--apply"], environ, service)
    target = tmp_path / "exports" / "sector_year.parquet"
    arguments = [
        "query",
        "--policy",
        "remote",
        "--accepted",
        "example-dataset.sector_year",
        "--sql",
        "SELECT * FROM {accepted}",
        "--parquet-out",
        str(target),
    ]
    report = _run(capsys, arguments, environ, service)
    assert report["parquet"]["rows"] == 5 and report["parquet"]["verified"] is True
    # The exported content hashes exactly like the accepted publication.
    plan = TablePlan.build(_source(), "example_db", "main")
    assert report["parquet"]["content_sha256"] == plan.content_sha256
    assert "never overwritten" in str(
        _run(capsys, arguments, environ, service, exit_code=4)["error"]
    )


def test_compare_records_where_each_policy_ran(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], service: Service, pinned: None
) -> None:
    environ = _env(tmp_path)
    _run(capsys, ["publish", *PINS, "--apply"], environ, service)
    policies = _run(capsys, ["compare", *PINS], environ, service)["policies"]
    assert policies["local"]["execution"]["basis"] == "policy"
    assert policies["remote"]["execution"]["remote_operators"]
    assert policies["hybrid"]["execution"]["runs"] == "local and remote"


class Error(Exception):
    """Stands in for duckdb.Error carrying MotherDuck's plan message."""


def test_quota_on_lite_reports_unavailable_history_as_unknown(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    service: Service,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = Session.execute

    def lite(self: Session, sql: str, parameters: list[object] | None = None) -> Any:
        if "compute_usage" in sql or "query_history" in sql:
            raise Error("MDExternalException: Query History is not available on your plan.")
        return original(self, sql, parameters)

    monkeypatch.setattr(Session, "execute", lite)
    report = _run(capsys, ["quota"], _env(tmp_path), service)
    compute = next(item for item in report["assessments"] if item["metric"] == "compute")
    assert compute["action"] == "unknown" and compute["used"] is None
    assert compute["method"] == "not available on this MotherDuck plan"
    assert (
        report["observations"]["query_activity"]["error"] == "not available on this MotherDuck plan"
    )


@pytest.fixture
def resolved() -> Iterator[list[Path]]:
    """A resolver that records the cache root it is given; the previous one is put back."""
    roots: list[Path] = []

    def resolver(
        dataset_id: str,
        catalog_sha256: str,
        parquet_sha256: str,
        *,
        backend: str,
        cache_root: Path,
        environ: Mapping[str, str] | None,
        root: Path | None,
    ) -> tuple[SourceTable, int]:
        roots.append(cache_root)
        return _source(), 4096

    previous = support.install_source_resolver(resolver)
    try:
        yield roots
    finally:
        support.install_source_resolver(previous)


def test_the_default_cache_is_read_when_the_parser_is_built(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    resolved: list[Path],
) -> None:
    """A deployment sets ``support.DEFAULT_CACHE`` after this module is imported; it applies."""
    monkeypatch.setattr(support, "DEFAULT_CACHE", tmp_path / "sources")
    environ = _env(tmp_path, MOTHERDUCK_TOKEN="")
    query = ["query", *PINS, "--sql", "SELECT count(*) FROM source"]
    assert _run(capsys, query, environ, Service())["rows"] == [[5]]
    assert _run(capsys, ["publish", *PINS], environ)["status"] == "preview"
    _run(capsys, [*query, "--cache-root", "elsewhere"], environ, Service())
    assert resolved == [tmp_path / "sources", tmp_path / "sources", Path("elsewhere")]


def test_without_an_installed_exporter_parquet_out_fails_loudly() -> None:
    """Without the exporter a deployment installs, ``export_parquet`` names the entry point."""
    previous = install_parquet_exporter(None)
    try:
        engine: Any = object()
        with pytest.raises(RuntimeError, match="No Parquet exporter is installed"):
            cli.export_parquet(engine, "SELECT 1", [], Path("out.parquet"))
    finally:
        assert install_parquet_exporter(previous) is None


def test_quota_needs_the_provider_registered(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    service: Service,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no ``motherduck`` provider registered, the registry's ``assess`` refuses the figures."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})
    with pytest.raises(KeyError, match="Unknown provider 'motherduck' in measurements"):
        main(["quota"], environ=_env(tmp_path), engines=service.engines)
    assert capsys.readouterr().out == ""
    assert service.closed == 2
