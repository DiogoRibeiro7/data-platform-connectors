"""The analytical engine: explicit policies, a guarded local default and no fallback."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_core.config.environment import default_root

from data_platform_connectors.analytical import engine as engine_module
from data_platform_connectors.analytical.engine import (
    DEFAULT_POLICY,
    AnalyticalEngine,
    AnalyticalError,
    Policy,
    motherduck_connector,
    parse_plan,
    quote,
    sanitise,
)
from data_platform_connectors.analytical.motherduck.settings import (
    MotherDuckSettings,
    resolve_motherduck,
)

pytest.importorskip("duckdb")

TOKEN = "dpltestAAAA.dpltestBBBB.dpltestCCCC"  # shaped like a token; not a credential


def _settings(tmp_path: Path) -> MotherDuckSettings:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.motherduck").write_text(
        f"MOTHERDUCK_TOKEN={TOKEN}\nMOTHERDUCK_DATABASE=example_db\n", encoding="utf-8"
    )
    environ = {"DPL_ENV_DIR": str(tmp_path)}
    return resolve_motherduck(environ=environ, root=default_root(environ))


def _never() -> Any:
    raise AssertionError("the connector must not be called")


def test_local_is_the_default_policy() -> None:
    assert DEFAULT_POLICY is Policy.LOCAL
    with AnalyticalEngine.local() as engine:
        result = engine.query("SELECT 6 * 7 AS answer, ? AS label", ("x",))
        assert (result.policy, result.columns, result.rows) == (
            Policy.LOCAL,
            ("answer", "label"),
            ((42, "x"),),
        )
        assert engine.scalar("SELECT count(*) FROM range(10)") == 10


@pytest.mark.parametrize(
    ("sql", "parameters"),
    [
        ("ATTACH 'md:example_db'", ()),
        ("ATTACH 'md:'", ()),
        ("SELECT * FROM 'MD:example_db.main.t'", ()),
        ("INSTALL motherduck", ()),
        ("LOAD motherduck", ()),
        ("LOAD md", ()),
        ("load 'md'", ()),
        ("SELECT * FROM read_parquet(?)", ("md:example_db",)),
    ],
)
def test_the_local_policy_refuses_motherduck_before_connecting(
    sql: str, parameters: tuple[str, ...]
) -> None:
    engine = AnalyticalEngine(Policy.LOCAL, _never)
    for call in (engine.query, engine.execute):
        with pytest.raises(AnalyticalError) as error:
            call(sql, parameters)
        assert error.value.policy is Policy.LOCAL
        assert "refuses MotherDuck" in error.value.category


def test_the_guard_does_not_refuse_ordinary_names() -> None:
    with AnalyticalEngine.local() as engine:
        engine.execute("CREATE TABLE amd (md INTEGER, cmd VARCHAR)")
        engine.execute("INSERT INTO amd VALUES (1, 'reload mdx')")
        assert engine.scalar("SELECT md FROM amd WHERE cmd = ?", ("reload mdx",)) == 1


def test_the_local_configuration_is_locked() -> None:
    with AnalyticalEngine.local() as engine:
        assert engine.scalar("SELECT current_setting('autoload_known_extensions')") is False
        assert engine.scalar("SELECT current_setting('autoinstall_known_extensions')") is False
        with pytest.raises(AnalyticalError) as error:
            engine.execute("SET autoload_known_extensions = true")
        assert error.value.policy is Policy.LOCAL


def test_failures_are_sanitised_and_never_retried_elsewhere() -> None:
    calls: list[str] = []

    def failing() -> Any:
        calls.append("remote")
        raise ConnectionError(f"could not reach the service with {TOKEN}")

    engine = AnalyticalEngine(Policy.REMOTE, failing)
    with pytest.raises(AnalyticalError) as error:
        engine.query("SELECT 1")
    assert calls == ["remote"]
    assert error.value.policy is Policy.REMOTE and error.value.operation == "connect"
    assert TOKEN not in str(error.value) and error.value.kind == "ConnectionError"
    assert error.value.__cause__ is None and error.value.__suppress_context__

    with AnalyticalEngine.local() as local, pytest.raises(AnalyticalError) as local_error:
        local.query("SELECT * FROM 'no_such_secret_table'")
    assert local_error.value.policy is Policy.LOCAL
    assert "no_such_secret_table" not in str(local_error.value)
    assert local_error.value.kind == "CatalogException"


def test_the_remote_policy_refuses_local_data_without_connecting() -> None:
    engine = AnalyticalEngine(Policy.REMOTE, _never)
    with pytest.raises(AnalyticalError) as error:
        engine.register("local_rows", object())
    assert error.value.policy is Policy.REMOTE


def test_local_engines_join_registered_arrow_tables() -> None:
    pa = pytest.importorskip("pyarrow")
    with AnalyticalEngine.local() as engine:
        engine.register("ids", pa.table({"id": [1, 2, 3]}))
        assert engine.scalar("SELECT sum(id) FROM ids") == 6
        engine.unregister("ids")
        with pytest.raises(AnalyticalError):
            engine.query("SELECT * FROM ids")


def test_motherduck_connections_carry_the_token_in_config_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _settings(tmp_path)
    seen: list[tuple[str, dict[str, str]]] = []

    def connect(target: str, config: dict[str, str]) -> SimpleNamespace:
        seen.append((target, config))
        return SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(engine_module, "_duckdb", lambda: SimpleNamespace(connect=connect))
    for policy in (Policy.REMOTE, Policy.HYBRID):
        AnalyticalEngine.motherduck(settings, policy).connection  # noqa: B018 - opens it
    AnalyticalEngine.motherduck(settings, Policy.REMOTE, with_database=False).connection  # noqa: B018
    assert [target for target, _ in seen] == [
        "md:example_db?saas_mode=true",
        "md:example_db",
        "md:?saas_mode=true",
    ]
    for target, config in seen:
        assert TOKEN not in target
        assert config == {"motherduck_token": TOKEN, "custom_user_agent": "data-platform-lab"}


def test_the_local_policy_has_no_motherduck_connector(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="never connects"):
        motherduck_connector(_settings(tmp_path), Policy.LOCAL)


@pytest.mark.parametrize(
    ("kind", "category"),
    [
        ("PermissionException", "not permitted under this policy"),
        ("IOException", "network or I/O failure"),
        ("InvalidInputException", "invalid input"),
        ("SomethingElse", "unexpected error"),
    ],
)
def test_sanitise_maps_classes_to_fixed_categories(kind: str, category: str) -> None:
    error = type(kind, (Exception,), {})(f"server text quoting {TOKEN}")
    result = sanitise(Policy.HYBRID, "query", error)
    assert category in result.category and result.kind == kind
    assert TOKEN not in str(result)


def test_close_is_idempotent_and_quiet() -> None:
    def broken_close() -> None:
        raise RuntimeError("close failed")

    engine = AnalyticalEngine(Policy.HYBRID, lambda: SimpleNamespace(close=broken_close))
    engine.connection  # noqa: B018 - opens it
    engine.close()
    engine.close()


def test_quote() -> None:
    assert quote('odd"name') == '"odd""name"'
    for bad in ("", "a\x00b"):
        with pytest.raises(ValueError):
            quote(bad)


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t VALUES (1)",
        "SELECT 1; SELECT 2",
        "PRAGMA version",
        "COPY (SELECT 1) TO 'out.csv'",
        "CREATE TABLE u AS SELECT 1",
    ],
)
def test_read_only_sessions_accept_one_select_only(sql: str) -> None:
    with AnalyticalEngine.local(read_only=True) as engine:
        assert engine.statement_types("SELECT 1") == ("SELECT",)
        with pytest.raises(AnalyticalError, match="only one SELECT"):
            engine.query(sql)
        for refused in (lambda: engine.execute("SELECT 1"), engine.transaction().__enter__):
            with pytest.raises(AnalyticalError, match="read-only"):
                refused()  # type: ignore[no-untyped-call]
        assert engine.scalar("SELECT 41 + ?", (1,)) == 42


def test_read_only_file_databases_open_read_only(tmp_path: Path) -> None:
    path = str(tmp_path / "lab.duckdb")
    with AnalyticalEngine.local(path) as writer:
        writer.execute("CREATE TABLE t AS SELECT 1 AS a")
    with AnalyticalEngine.local(path, read_only=True) as reader:
        assert reader.connection.execute("SELECT count(*) FROM t").fetchone() == (1,)
        with pytest.raises(Exception, match="read-only"):
            reader.connection.execute("INSERT INTO t VALUES (2)")


def test_streams_arrow_and_inspection() -> None:
    pytest.importorskip("pyarrow")
    with AnalyticalEngine.local() as engine:
        sizes = [batch.num_rows for batch in engine.stream("SELECT * FROM range(10)", batch_size=4)]
        assert sum(sizes) == 10 and max(sizes) <= 4
        table = engine.arrow("SELECT i, i * 2 AS twice FROM range(?) t(i)", (3,))
        assert table.column_names == ["i", "twice"] and table.num_rows == 3
        with pytest.raises(ValueError):
            next(engine.stream("SELECT 1", batch_size=0))
        with pytest.raises(AnalyticalError):
            engine.arrow("CREATE TABLE x (a INT)")
        engine.execute("CREATE TABLE facts (id INTEGER, label VARCHAR)")
        assert engine.tables("memory", "main") == [
            {"table_name": "facts", "estimated_size": 0, "column_count": 2}
        ]
        assert engine.columns("memory", "main", "facts") == (
            ("id", "INTEGER"),
            ("label", "VARCHAR"),
        )
        health = engine.health()
        assert health["healthy"] is True and health["policy"] == "local"


def test_transactions_commit_or_roll_back() -> None:
    with AnalyticalEngine.local() as engine:
        engine.execute("CREATE TABLE t (a INTEGER)")
        with engine.transaction():
            engine.execute("INSERT INTO t VALUES (1)")
        with pytest.raises(RuntimeError), engine.transaction():
            engine.execute("INSERT INTO t VALUES (2)")
            raise RuntimeError("abort")
        assert engine.query("SELECT a FROM t").rows == ((1,),)


def test_execution_locations_come_from_plans_not_policies() -> None:
    with AnalyticalEngine.local() as engine:
        assert engine.explain("SELECT 1").describe() == {
            "runs": "local",
            "basis": "policy",
            "local_operators": [],
            "remote_operators": [],
        }
        with pytest.raises(AnalyticalError):
            engine.explain("INSERT INTO t VALUES (1)")
    text = "╭─ Download Source (L) ──╮\n╭─ Hash Group By (R) ──╮\n╭─ Seq Scan (R) ──╮"
    plan = parse_plan(Policy.REMOTE, text)
    assert (plan.runs, plan.local_operators, plan.remote_operators) == (
        "local and remote",
        ("Download Source",),
        ("Hash Group By", "Seq Scan"),
    )
    assert parse_plan(Policy.REMOTE, "╭─ Seq Scan (R) ──╮").runs == "remote"
    assert parse_plan(Policy.HYBRID, "┌───┐ PROJECTION └───┘").runs == "unknown"


def test_plan_limited_features_get_a_fixed_category() -> None:
    error = type("Error", (Exception,), {})(
        f"MDExternalException: Query History is not available on your plan ({TOKEN})."
    )
    result = sanitise(Policy.REMOTE, "query", error)
    assert result.category == "not available on this MotherDuck plan"
    assert TOKEN not in str(result) and "Query History" not in str(result)
