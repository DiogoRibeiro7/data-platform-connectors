"""Byte-equality of the analytical engine and the MotherDuck modules with data-platform-lab.

The engine's execution policies (the local policy's refusal of MotherDuck references, its locked
extension settings, SaaS mode for remote sessions, read-only sessions that accept one ``SELECT``
as typed by DuckDB's parser), its sanitised errors, the content-addressed table names, the ledger
DDL, every statement a publication sends with its parameters, the receipts and the account
reports must not change when the lab starts importing these modules from here: the tables and
ledger entries already written in MotherDuck depend on them. Every expected value below was
computed by running the scenario code in this file against the lab's own modules at
``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src``, with DuckDB 2.0.1 and pyarrow
26.0.1) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and frozen here. All inputs are
neutral examples.
"""

from __future__ import annotations

import sys
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from functools import cache, partial
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from data_platform_connectors.analytical import engine as analytical_engine
from data_platform_connectors.analytical.motherduck import account as motherduck_account
from data_platform_connectors.analytical.motherduck import publication as motherduck_publication

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Scenario code. It was run against the lab's analytical/engine.py, motherduck/account.py and
# motherduck/publication.py at SOURCE_COMMIT to compute FROZEN, and the tests below run it,
# unchanged, against this package's modules. DuckDB is replaced by recording stand-ins (a
# connection, a relation, the duckdb module and pyarrow) that answer from scripted state, so
# every statement and its parameters are recorded in order; only the parser decisions use
# DuckDB's real parser, and the Arrow types real pyarrow. All names are neutral examples and the
# token is fake; logs show it as <token>.

TOKEN = "dpltestAAAA.dpltestBBBB.dpltestCCCC"  # shaped like a token; not a credential
DATABASE = "example_db"
SCHEMA = "main"
CATALOG = "c" * 64
PARQUET = "0123456789abcdef" * 4
PLAN_TEXT = "\n".join(
    (
        "╭─ Download Source (L) ─────╮",
        "╭─ Hash Join (L) ───────────╮",
        "╭─ Hash Group By (R) ───────╮",
        "╭─ Seq Scan (R) ────────────╮",
    )
)
Answer = tuple[tuple[str, ...], list[tuple[object, ...]]]
Responder = Callable[[str, list[object]], Answer]


class _Shown:
    """A recorded value whose ``repr`` is ``text``."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


def _show(value: Any) -> str:
    """``repr`` with the token masked; an object without a ``repr`` of its own by its type."""
    shown = repr(value)
    if shown == object.__repr__(value):
        shown = f"<{type(value).__name__}>"
    return shown.replace(TOKEN, "<token>")


def _plain(value: Any) -> Any:
    """An outcome as plain data: enums by value, containers as lists and dicts, others by repr."""
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, str):
        return str(value).replace(TOKEN, "<token>")
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    return _show(value)


def _raised(error: BaseException) -> str:
    cause = "" if error.__cause__ is None else f" (from {type(error.__cause__).__name__})"
    return f"raised {type(error).__name__}: {_plain(str(error))}{cause}"


def _outcome(function: Callable[[], Any]) -> Any:
    """What ``function`` returned, as plain data, or what it raised."""
    try:
        return _plain(function())
    except Exception as error:
        return _raised(error)


class _Recorder:
    """The ordered log of every call made on the stand-ins, and of each step's outcome."""

    def __init__(self) -> None:
        self.log: list[str] = []

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        shown = [_show(item) for item in args]
        shown += [f"{key}={_show(item)}" for key, item in kwargs.items()]
        self.log.append(f"{name}({', '.join(shown)})")

    def step(self, function: Callable[[], Any]) -> None:
        try:
            result = function()
        except Exception as error:
            self.log.append(_raised(error))
        else:
            self.log.append(f"returned {_show(_plain(result))}")


def _nothing(sql: str, parameters: list[object]) -> Answer:
    return (), []


def _duckdb_error(kind: str, message: str) -> Exception:
    """An exception named like a DuckDB exception class; the engine maps class names."""
    error_type: type[Exception] = type(kind, (Exception,), {})
    return error_type(message)


class _Cursor:
    def __init__(self, answer: Answer) -> None:
        columns, self.rows = answer
        self.description = [(name,) for name in columns] or None

    def fetchall(self) -> list[tuple[object, ...]]:
        return list(self.rows)


class _Relation:
    def __init__(self, recorder: _Recorder, answer: Answer) -> None:
        self.recorder = recorder
        self.rows = answer[1]

    def to_arrow_table(self) -> _Shown:
        self.recorder.record("relation.to_arrow_table")
        return _Shown(f"<arrow table of {len(self.rows)} rows>")

    def to_arrow_reader(self, batch_size: int) -> list[_Shown]:
        self.recorder.record("relation.to_arrow_reader", batch_size)
        starts = range(0, len(self.rows), batch_size)
        return [_Shown(f"<batch of {len(self.rows[i : i + batch_size])} rows>") for i in starts]


class _Connection:
    """A recording stand-in for a DuckDB connection; ``respond`` answers every statement.

    ``parser`` (a real DuckDB connection) parses statements when given; otherwise each
    ``;``-separated part is typed by its first word.
    """

    def __init__(
        self,
        recorder: _Recorder,
        name: str,
        respond: Responder,
        parser: Any = None,
        close_error: Exception | None = None,
    ) -> None:
        self.recorder = recorder
        self.name = name
        self.respond = respond
        self.parser = parser
        self.close_error = close_error

    def execute(self, sql: str, *args: Any) -> _Cursor:
        self.recorder.record(f"{self.name}.execute", sql, *args)
        return _Cursor(self.respond(sql, list(args[0]) if args else []))

    def sql(self, query: str, params: list[object] | None = None) -> _Relation:
        self.recorder.record(f"{self.name}.sql", query, params=params)
        return _Relation(self.recorder, self.respond(query, params or []))

    def extract_statements(self, query: str) -> Any:
        self.recorder.record(f"{self.name}.extract_statements", query)
        if self.parser is not None:
            return self.parser.extract_statements(query)
        parts = [part.split()[0].upper() for part in query.split(";") if part.strip()]
        return [SimpleNamespace(type=SimpleNamespace(name=part)) for part in parts]

    def register(self, name: str, table: Any) -> None:
        self.recorder.record(f"{self.name}.register", name, table)

    def unregister(self, name: str) -> None:
        self.recorder.record(f"{self.name}.unregister", name)

    def close(self) -> None:
        self.recorder.record(f"{self.name}.close")
        if self.close_error is not None:
            raise self.close_error


def _connector(
    recorder: _Recorder, name: str, respond: Responder = _nothing, parser: Any = None
) -> Callable[[], _Connection]:
    def connect() -> _Connection:
        recorder.record(f"{name}.connect")
        return _Connection(recorder, name, respond, parser)

    return connect


def _fake_duckdb(recorder: _Recorder) -> SimpleNamespace:
    """A recording stand-in for the duckdb module: ``connect`` returns a recording connection."""

    def connect(target: str, *args: Any, **kwargs: Any) -> _Connection:
        recorder.record("duckdb.connect", target, *args, **kwargs)
        return _Connection(recorder, "connection", _nothing)

    return SimpleNamespace(connect=connect)


def _missing(name: str) -> Any:
    raise ModuleNotFoundError(f"No module named {name!r}")


@contextmanager
def _swapped(module: Any, name: str, value: Any) -> Iterator[None]:
    original = getattr(module, name)
    setattr(module, name, value)
    try:
        yield
    finally:
        setattr(module, name, original)


def _motherduck_settings(engine: Any) -> Any:
    """Settings built with the classes of the module the engine imports them from."""
    settings = sys.modules[engine.MotherDuckSettings.__module__]
    return settings.MotherDuckSettings(
        token=settings.Secret(TOKEN),
        database=DATABASE,
        schema=SCHEMA,
        organization=None,
        sources={},
    )


def _query(subject: Any, sql: str, parameters: Sequence[object] = ()) -> dict[str, object]:
    result = subject.query(sql, parameters)
    return {"policy": result.policy, "columns": result.columns, "rows": result.rows}


def _engine_state(subject: Any) -> dict[str, object]:
    return {"policy": subject.policy, "read_only": subject.read_only}


def _health(subject: Any) -> dict[str, object]:
    health = subject.health()
    return {"keys": sorted(health), "policy": health["policy"], "healthy": health["healthy"]}


def _stream(subject: Any, sql: str, batch_size: int) -> list[Any]:
    return list(subject.stream(sql, batch_size=batch_size))


def _transaction(subject: Any, statement: str | None, fail: bool) -> str:
    with subject.transaction():
        if statement is not None:
            subject.execute(statement)
        if fail:
            raise RuntimeError("abort")
    return "committed"


# Engine: the local and MotherDuck connectors, with DuckDB replaced by a recording module.

LOCAL_TARGETS: list[tuple[str, bool]] = [
    (":memory:", False),
    (":memory:", True),
    ("example.duckdb", False),
    ("example.duckdb", True),
    ("data/example.duckdb", True),
]


def connector_calls(engine: Any) -> dict[str, list[str]]:
    logs: dict[str, list[str]] = {}
    settings = _motherduck_settings(engine)
    for path, read_only in LOCAL_TARGETS:
        recorder = _Recorder()
        with _swapped(engine, "_duckdb", partial(_fake_duckdb, recorder)):
            subject = engine.AnalyticalEngine.local(path, read_only=read_only)
            recorder.step(partial(_engine_state, subject))
            recorder.step(partial(getattr, subject, "connection"))
            recorder.step(partial(getattr, subject, "connection"))
            recorder.step(subject.close)
            recorder.step(subject.close)
        logs[f"local {path} read_only={read_only}"] = recorder.log
    for policy in (engine.Policy.REMOTE, engine.Policy.HYBRID):
        for with_database in (True, False):
            for read_only in (False, True):
                recorder = _Recorder()
                with _swapped(engine, "_duckdb", partial(_fake_duckdb, recorder)):
                    subject = engine.AnalyticalEngine.motherduck(
                        settings, policy, with_database=with_database, read_only=read_only
                    )
                    recorder.step(partial(_engine_state, subject))
                    recorder.step(partial(getattr, subject, "connection"))
                    recorder.step(subject.close)
                name = f"motherduck {policy.value} with_database={with_database}"
                logs[f"{name} read_only={read_only}"] = recorder.log
    recorder = _Recorder()
    recorder.step(partial(engine.motherduck_connector, settings, engine.Policy.LOCAL))
    recorder.step(partial(engine.AnalyticalEngine.motherduck, settings, engine.Policy.LOCAL))
    logs["motherduck local"] = recorder.log
    recorder = _Recorder()
    with _swapped(engine, "import_module", _missing):
        recorder.step(partial(_query, engine.AnalyticalEngine.local(), "SELECT 1"))
        for policy in (engine.Policy.REMOTE, engine.Policy.HYBRID):
            subject = engine.AnalyticalEngine.motherduck(settings, policy)
            recorder.step(partial(_query, subject, "SELECT 1"))
    logs["without duckdb"] = recorder.log
    return logs


# Engine: the local policy's guard against MotherDuck references, under every policy.

GUARD_CASES: list[tuple[str, tuple[object, ...]]] = [
    ("ATTACH 'md:example_db'", ()),
    ("ATTACH 'md:'", ()),
    ("ATTACH 'motherduck:example_db'", ()),
    ("SELECT * FROM 'MD:example_db.main.t'", ()),
    ("INSTALL motherduck", ()),
    ("LOAD MotherDuck", ()),
    ("LOAD md", ()),
    ("load 'md'", ()),
    ('INSTALL "md"', ()),
    ("FORCE INSTALL md", ()),
    ("SELECT * FROM read_parquet(?)", ("md:example_db",)),
    ("SELECT ?, ?", (1, "MotherDuck")),
    ("SELECT md FROM amd WHERE cmd = ?", ("reload mdx",)),
    ("SELECT 'cmd:x' AS amd", ()),
    ("SELECT ?, ?, ?", (1, b"md:", None)),
    ("LOAD httpfs", ()),
    ("INSTALL spatial FROM community", ()),
    ("SELECT * FROM read_csv('example.csv')", ()),
    ("COPY (SELECT 1) TO 'example.parquet'", ()),
    ("SET autoload_known_extensions = true", ()),
    ("ATTACH 'example.duckdb' AS example", ()),
]


def policy_decisions(engine: Any) -> dict[str, dict[str, list[str]]]:
    decisions: dict[str, dict[str, list[str]]] = {}
    for sql, parameters in GUARD_CASES:
        case: dict[str, list[str]] = {}
        for policy in engine.Policy:
            for call in ("query", "execute"):
                recorder = _Recorder()
                subject = engine.AnalyticalEngine(policy, _connector(recorder, "connection"))
                if call == "query":
                    recorder.step(partial(_query, subject, sql, parameters))
                else:
                    recorder.step(partial(subject.execute, sql, parameters))
                case[f"{policy.value} {call}"] = recorder.log
        decisions[f"{sql} {parameters!r}"] = case
    return decisions


# Engine: read-only sessions accept one SELECT, typed by DuckDB's own parser.

READ_ONLY_CASES = [
    "SELECT 1",
    "SELECT 1;",
    "  select 41 + 1  ",
    "WITH t AS (SELECT 1 AS a) SELECT a FROM t",
    "FROM range(3)",
    "VALUES (1), (2)",
    "SELECT * FROM read_csv('example.csv')",
    "SELECT 1; SELECT 2",
    "INSERT INTO t VALUES (1)",
    "UPDATE t SET a = 1",
    "DELETE FROM t",
    "CREATE TABLE u AS SELECT 1",
    "DROP TABLE t",
    "COPY (SELECT 1) TO 'out.csv'",
    "EXPORT DATABASE 'example_dir'",
    "PRAGMA version",
    "CALL pragma_version()",
    "EXPLAIN SELECT 1",
    "ATTACH 'example.duckdb' AS example",
    "DETACH example",
    "INSTALL httpfs",
    "LOAD httpfs",
    "SET threads = 1",
    "BEGIN TRANSACTION",
    "SELEC 1",
    "",
]


def read_only_decisions(engine: Any, duckdb: Any) -> dict[str, list[str]]:
    logs: dict[str, list[str]] = {}
    parser = duckdb.connect(":memory:")
    try:
        for sql in READ_ONLY_CASES:
            recorder = _Recorder()
            connector = _connector(recorder, "connection", parser=parser)
            subject = engine.AnalyticalEngine(engine.Policy.HYBRID, connector, read_only=True)
            recorder.step(partial(subject.statement_types, sql))
            recorder.step(partial(_query, subject, sql))
            writer = engine.AnalyticalEngine(engine.Policy.HYBRID, connector)
            recorder.step(partial(writer.arrow, sql))
            logs[sql] = recorder.log
    finally:
        parser.close()
    recorder = _Recorder()
    subject = engine.AnalyticalEngine(
        engine.Policy.HYBRID, _connector(recorder, "connection"), read_only=True
    )
    recorder.step(partial(subject.execute, "SELECT 1"))
    recorder.step(partial(_transaction, subject, None, False))
    recorder.step(partial(subject.register, "rows", _Shown("<arrow table>")))
    logs["read-only refusals"] = recorder.log
    return logs


# Engine: every statement it sends itself, results, failures and the pure helpers.


def _canned(sql: str, parameters: list[object]) -> Answer:
    if sql.startswith("SELECT table_name, estimated_size, column_count FROM duckdb_tables()"):
        return ("table_name", "estimated_size", "column_count"), [("facts", 2, 3), ("tags", 0, 1)]
    if sql.startswith("SELECT column_name, upper(data_type) FROM information_schema.columns"):
        return ("column_name", "upper(data_type)"), [("id", "INTEGER"), ("label", "VARCHAR")]
    if sql.startswith("EXPLAIN "):
        return ("explain_key", "explain_value"), [("physical_plan", PLAN_TEXT)]
    if sql == "SELECT 1":
        return ("1",), [(1,)]
    if sql.startswith("SELECT * FROM range(5)"):
        return ("range",), [(index,) for index in range(5)]
    if sql.startswith("SELECT * FROM missing"):
        raise _duckdb_error("CatalogException", "Table missing does not exist in example_db")
    if sql.startswith("INSERT INTO conflict"):
        raise _duckdb_error("ConstraintException", "Duplicate key 'example' in example_db")
    if sql.startswith("SELECT * FROM plan_limited"):
        raise _duckdb_error("Error", f"Query History is not available on your plan ({TOKEN})")
    return (), []


def engine_statements(engine: Any) -> dict[str, list[str]]:
    logs: dict[str, list[str]] = {}
    policies = list(engine.Policy)

    def subject_for(recorder: _Recorder, policy: Any) -> Any:
        return engine.AnalyticalEngine(policy, _connector(recorder, "connection", _canned))

    for policy in policies:
        recorder = _Recorder()
        subject = subject_for(recorder, policy)
        recorder.step(partial(subject.tables, DATABASE, SCHEMA))
        recorder.step(partial(subject.columns, DATABASE, SCHEMA, "facts"))
        recorder.step(partial(_health, subject))
        recorder.step(partial(subject.scalar, "SELECT count(*) FROM empty"))
        recorder.step(partial(subject.scalar, "SELECT 1"))
        recorder.step(partial(_query, subject, "SELECT * FROM range(5) WHERE ? < ?", (1, 2)))
        recorder.step(partial(subject.execute, "CREATE TABLE facts (id INTEGER)", ()))
        recorder.step(partial(subject.execute, "INSERT INTO facts VALUES (?)", [7]))
        logs[f"{policy.value} inspection"] = recorder.log

        recorder = _Recorder()
        subject = subject_for(recorder, policy)
        recorder.step(partial(subject.explain, "SELECT * FROM facts WHERE id = ?", (1,)))
        recorder.step(partial(subject.explain, "INSERT INTO facts VALUES (1)"))
        recorder.step(partial(subject.explain, "SELECT 1; SELECT 2"))
        logs[f"{policy.value} explain"] = recorder.log

        recorder = _Recorder()
        subject = subject_for(recorder, policy)
        recorder.step(partial(subject.arrow, "SELECT * FROM range(5)"))
        recorder.step(partial(subject.arrow, "SELECT * FROM range(5) WHERE ?", (True,)))
        recorder.step(partial(subject.arrow, "CREATE TABLE x (a INT)"))
        recorder.step(partial(_stream, subject, "SELECT * FROM range(5)", 2))
        recorder.step(partial(_stream, subject, "SELECT * FROM range(5) WHERE ?", 10_000))
        recorder.step(partial(_stream, subject, "SELECT * FROM range(5)", 1_000_000))
        for size in (0, -1, 1_000_001):
            recorder.step(partial(_stream, subject, "SELECT 1", size))
        recorder.step(partial(_stream, subject, "DELETE FROM facts", 1))
        logs[f"{policy.value} arrow and stream"] = recorder.log

        recorder = _Recorder()
        subject = subject_for(recorder, policy)
        recorder.step(partial(_transaction, subject, "INSERT INTO facts VALUES (1)", False))
        recorder.step(partial(_transaction, subject, "INSERT INTO facts VALUES (2)", True))
        recorder.step(partial(_transaction, subject, "INSERT INTO conflict VALUES (3)", False))
        logs[f"{policy.value} transactions"] = recorder.log

        recorder = _Recorder()
        subject = subject_for(recorder, policy)
        recorder.step(partial(subject.register, "rows", _Shown("<arrow table>")))
        recorder.step(partial(subject.unregister, "rows"))
        recorder.step(partial(_query, subject, "SELECT * FROM missing WHERE secret = ?", ("x",)))
        recorder.step(partial(subject.execute, "INSERT INTO conflict VALUES (1)"))
        recorder.step(partial(_query, subject, "SELECT * FROM plan_limited"))
        recorder.step(subject.close)
        recorder.step(subject.close)
        logs[f"{policy.value} local data and failures"] = recorder.log

    recorder = _Recorder()
    guarded = subject_for(recorder, engine.Policy.LOCAL)
    for call in (guarded.arrow, guarded.explain, partial(_stream, guarded, batch_size=5)):
        recorder.step(partial(call, "ATTACH 'md:example_db'"))
    recorder.step(partial(guarded.statement_types, "SELECT 1; SELECT 2"))
    logs["local guard before parsing"] = recorder.log

    recorder = _Recorder()

    def refuse_connection() -> Any:
        recorder.record("connection.connect")
        raise ConnectionError(f"could not reach the service with {TOKEN}")

    def broken_close() -> _Connection:
        recorder.record("connection.connect")
        return _Connection(recorder, "connection", _canned, close_error=OSError("close failed"))

    for policy in policies:
        failing = engine.AnalyticalEngine(policy, refuse_connection)
        recorder.step(partial(_query, failing, "SELECT 1"))
        recorder.step(partial(failing.execute, "SELECT 1"))
        closing = engine.AnalyticalEngine(policy, broken_close)
        recorder.step(partial(getattr, closing, "connection"))
        recorder.step(closing.close)
        recorder.step(closing.close)
    logs["connection failures"] = recorder.log
    return logs


SANITISED_KINDS = [
    "CatalogException",
    "BinderException",
    "ParserException",
    "ConstraintException",
    "PermissionException",
    "IOException",
    "HTTPException",
    "InvalidInputException",
    "ConversionException",
    "TransactionException",
    "OutOfMemoryException",
    "InterruptException",
    "SomethingElse",
    "ValueError",
]
QUOTED = ["plain", 'odd"name', '""', "with space", "MixedCase", "ünï", "a.b", "-", "x" * 70]
PLANS = [
    PLAN_TEXT,
    "╭─ Seq Scan (R) ──╮",
    "╭─ Download Source (L) ──╮",
    "┌───┐ PROJECTION └───┘",
    "",
    "─ hash_join_2 (R) ─ Filter (L) ─ 9Bad (R)",
    "─ Seq Scan (X) ─",
]


def engine_helpers(engine: Any) -> dict[str, Any]:
    helpers: dict[str, Any] = {
        "policies": [(policy.name, policy.value) for policy in engine.Policy],
        "default policy": engine.DEFAULT_POLICY,
    }
    for policy in engine.Policy:
        for kind in SANITISED_KINDS:
            error = _duckdb_error(kind, f"server text quoting {TOKEN}")
            sanitised = engine.sanitise(policy, "query", error)
            helpers[f"sanitise {policy.value} {kind}"] = [
                str(sanitised),
                sanitised.policy,
                sanitised.operation,
                sanitised.category,
                sanitised.kind,
            ]
    phrase = _duckdb_error("MDException", "Feature X is NOT available on your plan, sorry")
    helpers["sanitise phrase"] = str(engine.sanitise(engine.Policy.REMOTE, "query", phrase))
    existing = engine.AnalyticalError(engine.Policy.HYBRID, "connect", "fixed", None)
    helpers["sanitise passes AnalyticalError through"] = (
        engine.sanitise(engine.Policy.LOCAL, "query", existing) is existing
    )
    helpers["error without kind"] = str(existing)
    for identifier in QUOTED:
        helpers[f"quote {identifier!r}"] = _outcome(partial(engine.quote, identifier))
    for bad in ("", "a\x00b"):
        helpers[f"quote {bad!r}"] = _outcome(partial(engine.quote, bad))
    for index, text in enumerate(PLANS):
        for policy in (engine.Policy.REMOTE, engine.Policy.HYBRID):
            plan = engine.parse_plan(policy, text)
            helpers[f"plan {index} {policy.value}"] = [plan.runs, plan.describe()]
    for basis in ("policy", "plan-markers", "unknown"):
        for local, remote in (((), ()), (("Scan",), ()), ((), ("Scan",)), (("A",), ("B",))):
            plan = engine.ExecutionPlan(engine.Policy.HYBRID, local, remote, basis)
            helpers[f"runs {basis} {local} {remote}"] = plan.runs
    return helpers


# Publication: content-addressed tables, their DDL and plans, built without a connection.

SOURCE_COLUMNS = (
    ("region", "VARCHAR"),
    ("year", "SMALLINT"),
    ("quarter", "integer"),
    ("units", "BIGINT"),
    ("share", "DOUBLE"),
    ("final", "BOOLEAN"),
    ("day", "DATE"),
    ("loaded_at", "TIMESTAMP"),
)
SOURCE_ROWS: tuple[tuple[object, ...], ...] = (
    ("north", 2024, 1, 120, 0.25, True, date(2024, 3, 31), datetime(2024, 4, 1, 6, 30)),
    ("south", 2024, 1, 80, 0.75, False, date(2024, 3, 31), datetime(2024, 4, 1, 6, 30, 15)),
    ("north", 2024, 2, None, None, None, None, None),
)
SOURCE_KEYS = ("region", "year", "quarter")


def _source(
    publication: Any,
    *,
    name: str = "example_units",
    columns: tuple[tuple[str, str], ...] = SOURCE_COLUMNS,
    keys: tuple[str, ...] = SOURCE_KEYS,
    rows: tuple[tuple[object, ...], ...] = SOURCE_ROWS,
    parquet: str = PARQUET,
) -> Any:
    return publication.SourceTable(
        dataset_id="example.units",
        name=name,
        columns=columns,
        keys=keys,
        catalog_sha256=CATALOG,
        parquet_sha256=parquet,
        rows=rows,
    )


def _plan_report(plan: Any, ledger: str) -> dict[str, object]:
    return {
        "table": plan.table,
        "qualified": _outcome(plan.qualified),
        "qualified ledger": _outcome(partial(plan.qualified, ledger)),
        "columns": plan.columns,
        "create_sql": _outcome(plan.create_sql),
        "content_sha256": plan.content_sha256,
        "profile": plan.profile(),
        "describe": plan.describe(),
    }


def publication_plans(publication: Any) -> dict[str, Any]:
    reports: dict[str, Any] = {
        "LEDGER": publication.LEDGER,
        "SOURCE_VIEW": publication.SOURCE_VIEW,
        "types": dict(publication._TYPES),
    }
    targets = [(DATABASE, SCHEMA), ('odd"db', "sch ema"), ("MixedCase", "Main"), ("", SCHEMA)]
    for database, schema in targets:
        reports[f"ledger_ddl {database!r} {schema!r}"] = _outcome(
            partial(publication.ledger_ddl, database, schema)
        )
    sources = {
        "all types": _source(publication),
        "other pin": _source(publication, parquet="f" * 64),
        "one column": _source(
            publication,
            name="t",
            columns=(("id", "bigint"),),
            keys=("id",),
            rows=((3,), (1,), (2,)),
        ),
        "empty": _source(publication, name="empty_table", rows=()),
    }
    for case, source in sources.items():
        for database, schema in targets:
            plan = publication.TablePlan.build(source, database, schema)
            reports[f"plan {case} {database!r} {schema!r}"] = _plan_report(plan, publication.LEDGER)
    refused = {
        "unmapped type": partial(
            _source, publication, columns=(*SOURCE_COLUMNS[:7], ("loaded_at", "TIMESTAMPTZ"))
        ),
        "decimal": partial(
            _source,
            publication,
            columns=(("id", "INTEGER"), ("amount", "DECIMAL(10,2)")),
            keys=("id",),
            rows=((1, None),),
        ),
        "duplicate keys": partial(_source, publication, rows=(SOURCE_ROWS[0], SOURCE_ROWS[0])),
        "null key": partial(
            _source, publication, rows=(("north", None, 1, 1, 0.5, True, None, None),)
        ),
    }
    for case, build in refused.items():
        reports[f"refused {case}"] = _outcome(partial(_build_plan, publication, build))
    return reports


def _build_plan(publication: Any, source: Callable[[], Any]) -> Any:
    return publication.TablePlan.build(source(), DATABASE, SCHEMA)


class _FakeArrow:
    """A recording stand-in for pyarrow: the types, arrays and table ``arrow_table`` builds."""

    def __init__(self, recorder: _Recorder) -> None:
        self.recorder = recorder
        self.Table = SimpleNamespace(from_arrays=self.from_arrays)

    def importer(self, name: str) -> Any:
        self.recorder.record("import_module", name)
        return self

    def __getattr__(self, name: str) -> Callable[..., _Shown]:
        def factory(*args: Any) -> _Shown:
            self.recorder.record(f"pa.{name}", *args)
            return _Shown(f"pa.{name}({', '.join(repr(item) for item in args)})")

        return factory

    def array(self, values: list[object], type: Any) -> _Shown:
        self.recorder.record("pa.array", values, type=type)
        return _Shown(f"<array of {len(values)}>")

    def from_arrays(self, arrays: list[Any], names: list[str]) -> _Shown:
        self.recorder.record("pa.Table.from_arrays", arrays, names=names)
        return _Shown("<arrow table>")


def arrow_calls(publication: Any) -> dict[str, list[str]]:
    logs: dict[str, list[str]] = {}
    sources = {
        "all types": _source(publication),
        "empty": _source(publication, rows=()),
        "unmapped": _source(
            publication, columns=(("id", "INTEGER"), ("amount", "DECIMAL(10,2)")), keys=("id",)
        ),
    }
    for case, source in sources.items():
        recorder = _Recorder()
        with _swapped(publication, "import_module", _FakeArrow(recorder).importer):
            recorder.step(partial(publication.arrow_table, source))
        logs[case] = recorder.log
    recorder = _Recorder()
    plan = publication.TablePlan.build(_source(publication), DATABASE, SCHEMA)
    with _swapped(publication, "import_module", _FakeArrow(recorder).importer):
        recorder.step(plan.arrow_table)
    logs["plan"] = recorder.log
    return logs


def arrow_tables(publication: Any) -> dict[str, Any]:
    """The Arrow tables real pyarrow builds for the sources."""
    tables: dict[str, Any] = {}
    for case, source in {
        "all types": _source(publication),
        "empty": _source(publication, rows=()),
    }.items():
        table = publication.arrow_table(source)
        tables[case] = {
            "schema": str(table.schema),
            "rows": table.to_pylist(),
            "num_rows": table.num_rows,
        }
    return tables


# Publication: the statements publish(), the ledger lookups and table_exists send, against a
# scripted MotherDuck (one database, its ledger and published tables) shared by both sessions.


class _World:
    """A scripted MotherDuck database; ``faults`` make one reconciliation gate fail."""

    def __init__(self, plan: Any, *, database: str = DATABASE, faults: Sequence[str] = ()) -> None:
        self.plan = plan
        self.database = database
        self.faults = set(faults)
        self.ledger_created = False
        self.tables: set[str] = set()
        self.ledger: list[tuple[object, ...]] = []

    def accept(self, content: str, table: str, accepted_at: str) -> None:
        self.ledger_created = True
        source = self.plan.source
        self.ledger.append(
            (
                source.dataset_id,
                source.parquet_sha256,
                source.catalog_sha256,
                content,
                table,
                len(source.rows),
                accepted_at,
            )
        )

    def respond(self, sql: str, parameters: list[object]) -> Answer:
        plan = self.plan
        rows = list(plan.source.rows)
        names = plan.source.column_names
        if sql == "SELECT current_database()":
            return ("current_database()",), [(self.database,)]
        if sql.startswith("CREATE TABLE IF NOT EXISTS "):
            self.ledger_created = True
            return (), []
        if sql.startswith("SELECT count(*) FROM information_schema.tables "):
            name = parameters[2]
            found = self.ledger_created if name == "dpl_publications" else name in self.tables
            return ("count_star()",), [(int(found),)]
        if sql.startswith("SELECT content_sha256, table_name, row_count, "):
            dataset, parquet = parameters
            return ("content_sha256", "table_name", "row_count", "accepted_at"), [
                (entry[3], entry[4], entry[5], entry[6])
                for entry in self.ledger
                if entry[0] == dataset and entry[1] == parquet
            ]
        if sql.startswith("CREATE TABLE "):
            if "create" in self.faults:
                raise _duckdb_error("IOException", f"upload failed for {self.database}")
            self.tables.add(plan.table)
            return (), []
        if sql.startswith("SELECT column_name, upper(data_type) "):
            columns = list(plan.columns)
            if "schema" in self.faults:
                columns[-1] = (columns[-1][0], "TIMESTAMP WITH TIME ZONE")
            return ("column_name", "upper(data_type)"), [tuple(column) for column in columns]
        if sql.startswith("SELECT count(*) FROM (SELECT DISTINCT "):
            return ("count_star()",), [(len(rows) - ("keys" in self.faults),)]
        if sql.startswith("SELECT count(*) FROM "):
            return ("count_star()",), [(len(rows) + ("row-count" in self.faults),)]
        if sql.startswith("SELECT count("):
            profile: list[object] = []
            for _, non_null, low, high in plan.profile():
                profile += [non_null, low, high]
            if "profile" in self.faults:
                profile[2] = "zzz"
            return tuple(f"p{index}" for index in range(len(profile))), [tuple(profile)]
        if sql.startswith("SELECT * FROM "):
            if "content" in self.faults:
                rows[0] = ("north", 2024, 1, 121, *rows[0][4:])
            return names, [tuple(row) for row in rows]
        if sql.startswith("INSERT INTO "):
            if "hidden" not in self.faults:
                self.ledger.append(tuple(parameters))
            return (), []
        if sql.startswith("SELECT table_name, parquet_sha256 FROM "):
            matching = sorted(
                (entry for entry in self.ledger if entry[0] == parameters[0]),
                key=lambda entry: str(entry[6]),
                reverse=True,
            )
            return ("table_name", "parquet_sha256"), [
                (entry[4], entry[1]) for entry in matching[:1]
            ]
        if sql.startswith("SELECT dataset_id, parquet_sha256, content_sha256, table_name, "):
            heading = ("dataset_id", "parquet_sha256", "content_sha256", "table_name")
            ordered = sorted(self.ledger, key=lambda entry: str(entry[6]), reverse=True)
            return (*heading, "row_count", "accepted_at"), [
                (entry[0], entry[1], entry[3], entry[4], entry[5], entry[6]) for entry in ordered
            ]
        raise AssertionError(f"unexpected statement: {sql}")


def _clock() -> Callable[[], str]:
    ticks = iter(range(60))
    return lambda: f"2026-12-07T10:00:{next(ticks):02d}+00:00"


def _publish(publication: Any, plan: Any, writer: Any, reader: Any) -> Any:
    return publication.publish(plan, writer, reader, clock=_clock()).describe()


PUBLICATION_CASES: dict[str, dict[str, Any]] = {
    "published": {},
    "reused": {"accepted": "same"},
    "recovered": {"table": True},
    "recovered after a failed acceptance": {"table": True, "ledger": True},
    "wrong database": {"database": "other_db"},
    "ledger records other content": {"accepted": "other content"},
    "ledger records another table": {"accepted": "other table"},
    "create fails": {"faults": ("create",)},
    "schema differs": {"faults": ("schema",)},
    "row count differs": {"faults": ("row-count",)},
    "duplicate keys": {"faults": ("keys",)},
    "profile differs": {"faults": ("profile",)},
    "content differs": {"faults": ("content",)},
    "acceptance not visible": {"faults": ("hidden",)},
    "reused, then content differs": {"accepted": "same", "faults": ("content",)},
}


def publication_runs(engine: Any, publication: Any) -> dict[str, dict[str, Any]]:
    runs: dict[str, dict[str, Any]] = {}
    for case, setup in PUBLICATION_CASES.items():
        recorder = _Recorder()
        plan = publication.TablePlan.build(_source(publication), DATABASE, SCHEMA)
        world = _World(
            plan, database=setup.get("database", DATABASE), faults=setup.get("faults", ())
        )
        if setup.get("table"):
            world.tables.add(plan.table)
        if setup.get("ledger"):
            world.ledger_created = True
        accepted = setup.get("accepted")
        if accepted is not None:
            content = "0" * 64 if accepted == "other content" else plan.content_sha256
            table = "example_units__000000000000" if accepted == "other table" else plan.table
            world.tables.add(plan.table)
            world.accept(content, table, "2026-12-01 09:00:00")
        writer = engine.AnalyticalEngine(
            engine.Policy.HYBRID, _connector(recorder, "writer", world.respond)
        )
        reader = engine.AnalyticalEngine(
            engine.Policy.REMOTE, _connector(recorder, "reader", world.respond)
        )
        arrow = _FakeArrow(recorder)
        with _swapped(publication, "import_module", arrow.importer):
            outcome = _outcome(partial(_publish, publication, plan, writer, reader))
        runs[case] = {"calls": recorder.log, "outcome": outcome, "ledger": _plain(world.ledger)}
    return runs


def ledger_lookups(engine: Any, publication: Any) -> dict[str, list[str]]:
    logs: dict[str, list[str]] = {}
    plan = publication.TablePlan.build(_source(publication), DATABASE, SCHEMA)
    other = publication.TablePlan.build(_source(publication, parquet="e" * 64), DATABASE, SCHEMA)
    for case in ("no ledger", "empty ledger", "two pins"):
        recorder = _Recorder()
        world = _World(plan)
        if case != "no ledger":
            world.ledger_created = True
        if case == "two pins":
            world.accept(plan.content_sha256, plan.table, "2026-12-01 09:00:00")
            world.ledger.append(
                (
                    "example.units",
                    "e" * 64,
                    CATALOG,
                    other.content_sha256,
                    other.table,
                    3,
                    "2026-12-02 09:00:00",
                )
            )
        subject = engine.AnalyticalEngine(
            engine.Policy.REMOTE, _connector(recorder, "reader", world.respond)
        )
        recorder.step(partial(publication.table_exists, subject, DATABASE, SCHEMA, plan.table))
        recorder.step(partial(publication.accepted, subject, plan))
        recorder.step(partial(publication.accepted, subject, other))
        recorder.step(
            partial(publication.latest_accepted, subject, DATABASE, SCHEMA, "example.units")
        )
        recorder.step(partial(publication.latest_accepted, subject, DATABASE, SCHEMA, "other"))
        recorder.step(partial(publication.ledger_rows, subject, DATABASE, SCHEMA))
        recorder.step(partial(publication.ledger_rows, subject, 'odd"db', "sch ema"))
        logs[case] = recorder.log
    return logs


# Account: the hybrid-session read, the organisation match and the plan gate.

ACCOUNT_PLANS = ["free", "lite", "Lite", "free_trial", "business", ""]
CONFIGURED: list[str | None] = [
    None,
    "example_user's Organization",
    "example_user",
    "Example_User",
    "another_org",
]


def account_reports(engine: Any, account: Any) -> dict[str, Any]:
    reports: dict[str, Any] = {"LITE_PLANS": sorted(account.LITE_PLANS)}
    for plan in ACCOUNT_PLANS:
        subject = account.Account(
            "example_user's Organization", "example_user", plan, "example-region-1"
        )
        for configured in CONFIGURED:
            reports[f"{plan!r} {configured!r}"] = {
                "match": subject.organization_match(configured),
                "describe": subject.describe(configured),
                "reads": _outcome(
                    partial(account.require_account, subject, configured, writes=False)
                ),
                "writes": _outcome(
                    partial(account.require_account, subject, configured, writes=True)
                ),
            }
    rows: dict[str, tuple[object, ...]] = {
        "strings": ("example_user's Organization", "example_user", "free", "example-region-1"),
        "non-strings": ("example_org", None, 1, b"region"),
    }
    for case, row in rows.items():
        for policy in engine.Policy:
            recorder = _Recorder()

            def answer(sql: str, parameters: list[object], row: Any = row) -> Answer:
                return ("org_name", "username", "org_type", "region"), [row]

            subject = engine.AnalyticalEngine(policy, _connector(recorder, "connection", answer))
            recorder.step(partial(account.read_account, subject))
            reports[f"read_account {case} {policy.value}"] = recorder.log
    return reports


def scenarios(engine: Any, account: Any, publication: Any) -> dict[str, Callable[[], Any]]:
    """Every scenario group, for the given engine, account and publication modules."""
    return {
        "connectors": partial(connector_calls, engine),
        "guard": partial(policy_decisions, engine),
        "read-only": lambda: read_only_decisions(engine, import_module("duckdb")),
        "statements": partial(engine_statements, engine),
        "helpers": partial(engine_helpers, engine),
        "plans": partial(publication_plans, publication),
        "arrow calls": partial(arrow_calls, publication),
        "arrow tables": partial(arrow_tables, publication),
        "publications": partial(publication_runs, engine, publication),
        "ledger lookups": partial(ledger_lookups, engine, publication),
        "accounts": partial(account_reports, engine, account),
    }


# The content-addressed table name: <table>__<Parquet SHA-256[:12]>.
TABLE = "example_units__0123456789ab"

# The canonical SHA-256 of the source rows.
CONTENT_SHA256 = "5447aaf7dd2370f26ef11df6ae72813e77e63e7d510f347de5d71bf8d0c05f4a"

# The ledger, created by the writing session before anything else.
LEDGER_DDL = (
    'CREATE TABLE IF NOT EXISTS "example_db"."main"."dpl_publications" (dataset_id VARCHAR '
    "NOT NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT NULL, content_sha256 "
    "VARCHAR NOT NULL, table_name VARCHAR NOT NULL, row_count BIGINT NOT NULL, accepted_at "
    "TIMESTAMP NOT NULL, PRIMARY KEY (dataset_id, parquet_sha256))"
)

# The single CREATE TABLE ... AS SELECT with explicit casts.
CREATE_SQL = (
    'CREATE TABLE "example_db"."main"."example_units__0123456789ab" AS SELECT '
    'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS "year", '
    'CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) AS "units", '
    'CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) AS "final", '
    'CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) AS "loaded_at" FROM '
    '"__dpl_source"'
)

# table_exists(), for the ledger and for the content-addressed table.
TABLE_EXISTS_SQL = (
    "SELECT count(*) FROM information_schema.tables WHERE table_catalog = ? AND table_schema = ? "
    "AND table_name = ?"
)

# accepted(): the ledger entry of one Parquet pin.
ACCEPTED_SQL = (
    "SELECT content_sha256, table_name, row_count, CAST(accepted_at AS VARCHAR) FROM "
    '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND parquet_sha256 = ?'
)

# AnalyticalEngine.columns(), the schema gate.
COLUMNS_SQL = (
    "SELECT column_name, upper(data_type) FROM information_schema.columns WHERE table_catalog = ? "
    "AND table_schema = ? AND table_name = ? ORDER BY ordinal_position"
)

# The row-count gate.
COUNT_SQL = 'SELECT count(*) FROM "example_db"."main"."example_units__0123456789ab"'

# The key-uniqueness gate.
DISTINCT_SQL = (
    'SELECT count(*) FROM (SELECT DISTINCT "region", "year", "quarter" FROM '
    '"example_db"."main"."example_units__0123456789ab")'
)

# The column-profile gate: non-null count, minimum and maximum of every column.
PROFILE_SQL = (
    'SELECT count("region"), min("region"), max("region"), count("year"), min("year"), '
    'max("year"), count("quarter"), min("quarter"), max("quarter"), count("units"), '
    'min("units"), max("units"), count("share"), min("share"), max("share"), '
    'count("final"), min("final"), max("final"), count("day"), min("day"), '
    'max("day"), count("loaded_at"), min("loaded_at"), max("loaded_at") FROM '
    '"example_db"."main"."example_units__0123456789ab"'
)

# The content-sha256 gate reads every row.
ROWS_SQL = 'SELECT * FROM "example_db"."main"."example_units__0123456789ab"'

# The acceptance, written only after every gate passed.
INSERT_SQL = (
    'INSERT INTO "example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, ?, CAST(? AS '
    "TIMESTAMP))"
)

# latest_accepted().
LATEST_SQL = (
    'SELECT table_name, parquet_sha256 FROM "example_db"."main"."dpl_publications" WHERE '
    "dataset_id = ? ORDER BY accepted_at DESC LIMIT 1"
)

# ledger_rows().
LEDGER_ROWS_SQL = (
    "SELECT dataset_id, parquet_sha256, content_sha256, table_name, row_count, CAST(accepted_at "
    'AS VARCHAR) AS accepted_at FROM "example_db"."main"."dpl_publications" ORDER BY '
    "accepted_at DESC"
)

# AnalyticalEngine.tables().
TABLES_SQL = (
    "SELECT table_name, estimated_size, column_count FROM duckdb_tables() WHERE database_name = ? "
    "AND schema_name = ? ORDER BY table_name"
)

# read_account(), in a hybrid session.
MD_USER_INFO_SQL = "SELECT org_name, username, org_type, region FROM md_user_info()"

# Frozen from the lab: {group: _plain(run()) for group, run in scenarios(...).items()}.
FROZEN: dict[str, Any] = {
    "connectors": {
        "local :memory: read_only=False": [
            "returned {'policy': 'local', 'read_only': False}",
            (
                "duckdb.connect(':memory:', config={'autoload_known_extensions': False, "
                "'autoinstall_known_extensions': False, 'allow_community_extensions': False})"
            ),
            "connection.execute('SET lock_configuration = true')",
            "returned '<_Connection>'",
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
            "returned None",
        ],
        "local :memory: read_only=True": [
            "returned {'policy': 'local', 'read_only': True}",
            (
                "duckdb.connect(':memory:', config={'autoload_known_extensions': False, "
                "'autoinstall_known_extensions': False, 'allow_community_extensions': False})"
            ),
            "connection.execute('SET lock_configuration = true')",
            "returned '<_Connection>'",
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
            "returned None",
        ],
        "local example.duckdb read_only=False": [
            "returned {'policy': 'local', 'read_only': False}",
            (
                "duckdb.connect('example.duckdb', config={'autoload_known_extensions': False, "
                "'autoinstall_known_extensions': False, 'allow_community_extensions': False})"
            ),
            "connection.execute('SET lock_configuration = true')",
            "returned '<_Connection>'",
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
            "returned None",
        ],
        "local example.duckdb read_only=True": [
            "returned {'policy': 'local', 'read_only': True}",
            (
                "duckdb.connect('example.duckdb', config={'autoload_known_extensions': False, "
                "'autoinstall_known_extensions': False, 'allow_community_extensions': False}, "
                "read_only=True)"
            ),
            "connection.execute('SET lock_configuration = true')",
            "returned '<_Connection>'",
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
            "returned None",
        ],
        "local data/example.duckdb read_only=True": [
            "returned {'policy': 'local', 'read_only': True}",
            (
                "duckdb.connect('data/example.duckdb', config={'autoload_known_extensions': "
                "False, 'autoinstall_known_extensions': False, 'allow_community_extensions': "
                "False}, read_only=True)"
            ),
            "connection.execute('SET lock_configuration = true')",
            "returned '<_Connection>'",
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
            "returned None",
        ],
        "motherduck remote with_database=True read_only=False": [
            "returned {'policy': 'remote', 'read_only': False}",
            (
                "duckdb.connect('md:example_db?saas_mode=true', config={'motherduck_token': "
                "'<token>', 'custom_user_agent': 'data-platform-lab'})"
            ),
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
        ],
        "motherduck remote with_database=True read_only=True": [
            "returned {'policy': 'remote', 'read_only': True}",
            (
                "duckdb.connect('md:example_db?saas_mode=true', config={'motherduck_token': "
                "'<token>', 'custom_user_agent': 'data-platform-lab'})"
            ),
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
        ],
        "motherduck remote with_database=False read_only=False": [
            "returned {'policy': 'remote', 'read_only': False}",
            (
                "duckdb.connect('md:?saas_mode=true', config={'motherduck_token': '<token>', "
                "'custom_user_agent': 'data-platform-lab'})"
            ),
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
        ],
        "motherduck remote with_database=False read_only=True": [
            "returned {'policy': 'remote', 'read_only': True}",
            (
                "duckdb.connect('md:?saas_mode=true', config={'motherduck_token': '<token>', "
                "'custom_user_agent': 'data-platform-lab'})"
            ),
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
        ],
        "motherduck hybrid with_database=True read_only=False": [
            "returned {'policy': 'hybrid', 'read_only': False}",
            (
                "duckdb.connect('md:example_db', config={'motherduck_token': '<token>', "
                "'custom_user_agent': 'data-platform-lab'})"
            ),
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
        ],
        "motherduck hybrid with_database=True read_only=True": [
            "returned {'policy': 'hybrid', 'read_only': True}",
            (
                "duckdb.connect('md:example_db', config={'motherduck_token': '<token>', "
                "'custom_user_agent': 'data-platform-lab'})"
            ),
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
        ],
        "motherduck hybrid with_database=False read_only=False": [
            "returned {'policy': 'hybrid', 'read_only': False}",
            (
                "duckdb.connect('md:', config={'motherduck_token': '<token>', "
                "'custom_user_agent': 'data-platform-lab'})"
            ),
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
        ],
        "motherduck hybrid with_database=False read_only=True": [
            "returned {'policy': 'hybrid', 'read_only': True}",
            (
                "duckdb.connect('md:', config={'motherduck_token': '<token>', "
                "'custom_user_agent': 'data-platform-lab'})"
            ),
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
        ],
        "motherduck local": [
            "raised ValueError: The local policy never connects to MotherDuck.",
            "raised ValueError: The local policy never connects to MotherDuck.",
        ],
        "without duckdb": [
            (
                "raised AnalyticalError: connect failed under the local policy: DuckDB is not "
                "installed (poetry install --extras motherduck, or analytics)."
            ),
            (
                "raised AnalyticalError: connect failed under the local policy: DuckDB is not "
                "installed (poetry install --extras motherduck, or analytics)."
            ),
            (
                "raised AnalyticalError: connect failed under the local policy: DuckDB is not "
                "installed (poetry install --extras motherduck, or analytics)."
            ),
        ],
    },
    "guard": {
        "ATTACH 'md:example_db' ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'md:example_db'\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'md:example_db'\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'md:example_db'\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'md:example_db'\", [])",
                "returned None",
            ],
        },
        "ATTACH 'md:' ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'md:'\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'md:'\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'md:'\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'md:'\", [])",
                "returned None",
            ],
        },
        "ATTACH 'motherduck:example_db' ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'motherduck:example_db'\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'motherduck:example_db'\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'motherduck:example_db'\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'motherduck:example_db'\", [])",
                "returned None",
            ],
        },
        "SELECT * FROM 'MD:example_db.main.t' ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM 'MD:example_db.main.t'\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM 'MD:example_db.main.t'\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM 'MD:example_db.main.t'\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM 'MD:example_db.main.t'\", [])",
                "returned None",
            ],
        },
        "INSTALL motherduck ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('INSTALL motherduck', [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('INSTALL motherduck', [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('INSTALL motherduck', [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('INSTALL motherduck', [])",
                "returned None",
            ],
        },
        "LOAD MotherDuck ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('LOAD MotherDuck', [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('LOAD MotherDuck', [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('LOAD MotherDuck', [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('LOAD MotherDuck', [])",
                "returned None",
            ],
        },
        "LOAD md ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('LOAD md', [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('LOAD md', [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('LOAD md', [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('LOAD md', [])",
                "returned None",
            ],
        },
        "load 'md' ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"load 'md'\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"load 'md'\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"load 'md'\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"load 'md'\", [])",
                "returned None",
            ],
        },
        'INSTALL "md" ()': {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('INSTALL \"md\"', [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('INSTALL \"md\"', [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('INSTALL \"md\"', [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('INSTALL \"md\"', [])",
                "returned None",
            ],
        },
        "FORCE INSTALL md ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('FORCE INSTALL md', [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('FORCE INSTALL md', [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('FORCE INSTALL md', [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('FORCE INSTALL md', [])",
                "returned None",
            ],
        },
        "SELECT * FROM read_parquet(?) ('md:example_db',)": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('SELECT * FROM read_parquet(?)', ['md:example_db'])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('SELECT * FROM read_parquet(?)', ['md:example_db'])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('SELECT * FROM read_parquet(?)', ['md:example_db'])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('SELECT * FROM read_parquet(?)', ['md:example_db'])",
                "returned None",
            ],
        },
        "SELECT ?, ? (1, 'MotherDuck')": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?', [1, 'MotherDuck'])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?', [1, 'MotherDuck'])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?', [1, 'MotherDuck'])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?', [1, 'MotherDuck'])",
                "returned None",
            ],
        },
        "SELECT md FROM amd WHERE cmd = ? ('reload mdx',)": {
            "local query": [
                "connection.connect()",
                "connection.execute('SELECT md FROM amd WHERE cmd = ?', ['reload mdx'])",
                "returned {'policy': 'local', 'columns': [], 'rows': []}",
            ],
            "local execute": [
                "connection.connect()",
                "connection.execute('SELECT md FROM amd WHERE cmd = ?', ['reload mdx'])",
                "returned None",
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('SELECT md FROM amd WHERE cmd = ?', ['reload mdx'])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('SELECT md FROM amd WHERE cmd = ?', ['reload mdx'])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('SELECT md FROM amd WHERE cmd = ?', ['reload mdx'])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('SELECT md FROM amd WHERE cmd = ?', ['reload mdx'])",
                "returned None",
            ],
        },
        "SELECT 'cmd:x' AS amd ()": {
            "local query": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "local execute": [
                (
                    "raised AnalyticalError: query failed under the local policy: the local "
                    "policy refuses MotherDuck references."
                ),
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"SELECT 'cmd:x' AS amd\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"SELECT 'cmd:x' AS amd\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"SELECT 'cmd:x' AS amd\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"SELECT 'cmd:x' AS amd\", [])",
                "returned None",
            ],
        },
        "SELECT ?, ?, ? (1, b'md:', None)": {
            "local query": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?, ?', [1, b'md:', None])",
                "returned {'policy': 'local', 'columns': [], 'rows': []}",
            ],
            "local execute": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?, ?', [1, b'md:', None])",
                "returned None",
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?, ?', [1, b'md:', None])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?, ?', [1, b'md:', None])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?, ?', [1, b'md:', None])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('SELECT ?, ?, ?', [1, b'md:', None])",
                "returned None",
            ],
        },
        "LOAD httpfs ()": {
            "local query": [
                "connection.connect()",
                "connection.execute('LOAD httpfs', [])",
                "returned {'policy': 'local', 'columns': [], 'rows': []}",
            ],
            "local execute": [
                "connection.connect()",
                "connection.execute('LOAD httpfs', [])",
                "returned None",
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('LOAD httpfs', [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('LOAD httpfs', [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('LOAD httpfs', [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('LOAD httpfs', [])",
                "returned None",
            ],
        },
        "INSTALL spatial FROM community ()": {
            "local query": [
                "connection.connect()",
                "connection.execute('INSTALL spatial FROM community', [])",
                "returned {'policy': 'local', 'columns': [], 'rows': []}",
            ],
            "local execute": [
                "connection.connect()",
                "connection.execute('INSTALL spatial FROM community', [])",
                "returned None",
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('INSTALL spatial FROM community', [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('INSTALL spatial FROM community', [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('INSTALL spatial FROM community', [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('INSTALL spatial FROM community', [])",
                "returned None",
            ],
        },
        "SELECT * FROM read_csv('example.csv') ()": {
            "local query": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM read_csv('example.csv')\", [])",
                "returned {'policy': 'local', 'columns': [], 'rows': []}",
            ],
            "local execute": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM read_csv('example.csv')\", [])",
                "returned None",
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM read_csv('example.csv')\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM read_csv('example.csv')\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM read_csv('example.csv')\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"SELECT * FROM read_csv('example.csv')\", [])",
                "returned None",
            ],
        },
        "COPY (SELECT 1) TO 'example.parquet' ()": {
            "local query": [
                "connection.connect()",
                "connection.execute(\"COPY (SELECT 1) TO 'example.parquet'\", [])",
                "returned {'policy': 'local', 'columns': [], 'rows': []}",
            ],
            "local execute": [
                "connection.connect()",
                "connection.execute(\"COPY (SELECT 1) TO 'example.parquet'\", [])",
                "returned None",
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"COPY (SELECT 1) TO 'example.parquet'\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"COPY (SELECT 1) TO 'example.parquet'\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"COPY (SELECT 1) TO 'example.parquet'\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"COPY (SELECT 1) TO 'example.parquet'\", [])",
                "returned None",
            ],
        },
        "SET autoload_known_extensions = true ()": {
            "local query": [
                "connection.connect()",
                "connection.execute('SET autoload_known_extensions = true', [])",
                "returned {'policy': 'local', 'columns': [], 'rows': []}",
            ],
            "local execute": [
                "connection.connect()",
                "connection.execute('SET autoload_known_extensions = true', [])",
                "returned None",
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute('SET autoload_known_extensions = true', [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute('SET autoload_known_extensions = true', [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute('SET autoload_known_extensions = true', [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute('SET autoload_known_extensions = true', [])",
                "returned None",
            ],
        },
        "ATTACH 'example.duckdb' AS example ()": {
            "local query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'example.duckdb' AS example\", [])",
                "returned {'policy': 'local', 'columns': [], 'rows': []}",
            ],
            "local execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'example.duckdb' AS example\", [])",
                "returned None",
            ],
            "remote query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'example.duckdb' AS example\", [])",
                "returned {'policy': 'remote', 'columns': [], 'rows': []}",
            ],
            "remote execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'example.duckdb' AS example\", [])",
                "returned None",
            ],
            "hybrid query": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'example.duckdb' AS example\", [])",
                "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            ],
            "hybrid execute": [
                "connection.connect()",
                "connection.execute(\"ATTACH 'example.duckdb' AS example\", [])",
                "returned None",
            ],
        },
    },
    "read-only": {
        "SELECT 1": [
            "connection.connect()",
            "connection.extract_statements('SELECT 1')",
            "returned ['SELECT']",
            "connection.extract_statements('SELECT 1')",
            "connection.execute('SELECT 1', [])",
            "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            "connection.connect()",
            "connection.extract_statements('SELECT 1')",
            "connection.sql('SELECT 1', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 0 rows>'",
        ],
        "SELECT 1;": [
            "connection.connect()",
            "connection.extract_statements('SELECT 1;')",
            "returned ['SELECT']",
            "connection.extract_statements('SELECT 1;')",
            "connection.execute('SELECT 1;', [])",
            "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            "connection.connect()",
            "connection.extract_statements('SELECT 1;')",
            "connection.sql('SELECT 1;', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 0 rows>'",
        ],
        "  select 41 + 1  ": [
            "connection.connect()",
            "connection.extract_statements('  select 41 + 1  ')",
            "returned ['SELECT']",
            "connection.extract_statements('  select 41 + 1  ')",
            "connection.execute('  select 41 + 1  ', [])",
            "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            "connection.connect()",
            "connection.extract_statements('  select 41 + 1  ')",
            "connection.sql('  select 41 + 1  ', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 0 rows>'",
        ],
        "WITH t AS (SELECT 1 AS a) SELECT a FROM t": [
            "connection.connect()",
            "connection.extract_statements('WITH t AS (SELECT 1 AS a) SELECT a FROM t')",
            "returned ['SELECT']",
            "connection.extract_statements('WITH t AS (SELECT 1 AS a) SELECT a FROM t')",
            "connection.execute('WITH t AS (SELECT 1 AS a) SELECT a FROM t', [])",
            "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            "connection.connect()",
            "connection.extract_statements('WITH t AS (SELECT 1 AS a) SELECT a FROM t')",
            "connection.sql('WITH t AS (SELECT 1 AS a) SELECT a FROM t', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 0 rows>'",
        ],
        "FROM range(3)": [
            "connection.connect()",
            "connection.extract_statements('FROM range(3)')",
            "returned ['SELECT']",
            "connection.extract_statements('FROM range(3)')",
            "connection.execute('FROM range(3)', [])",
            "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            "connection.connect()",
            "connection.extract_statements('FROM range(3)')",
            "connection.sql('FROM range(3)', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 0 rows>'",
        ],
        "VALUES (1), (2)": [
            "connection.connect()",
            "connection.extract_statements('VALUES (1), (2)')",
            "returned ['SELECT']",
            "connection.extract_statements('VALUES (1), (2)')",
            "connection.execute('VALUES (1), (2)', [])",
            "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            "connection.connect()",
            "connection.extract_statements('VALUES (1), (2)')",
            "connection.sql('VALUES (1), (2)', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 0 rows>'",
        ],
        "SELECT * FROM read_csv('example.csv')": [
            "connection.connect()",
            "connection.extract_statements(\"SELECT * FROM read_csv('example.csv')\")",
            "returned ['SELECT']",
            "connection.extract_statements(\"SELECT * FROM read_csv('example.csv')\")",
            "connection.execute(\"SELECT * FROM read_csv('example.csv')\", [])",
            "returned {'policy': 'hybrid', 'columns': [], 'rows': []}",
            "connection.connect()",
            "connection.extract_statements(\"SELECT * FROM read_csv('example.csv')\")",
            "connection.sql(\"SELECT * FROM read_csv('example.csv')\", params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 0 rows>'",
        ],
        "SELECT 1; SELECT 2": [
            "connection.connect()",
            "connection.extract_statements('SELECT 1; SELECT 2')",
            "returned ['SELECT', 'SELECT']",
            "connection.extract_statements('SELECT 1; SELECT 2')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('SELECT 1; SELECT 2')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "INSERT INTO t VALUES (1)": [
            "connection.connect()",
            "connection.extract_statements('INSERT INTO t VALUES (1)')",
            "returned ['INSERT']",
            "connection.extract_statements('INSERT INTO t VALUES (1)')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('INSERT INTO t VALUES (1)')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "UPDATE t SET a = 1": [
            "connection.connect()",
            "connection.extract_statements('UPDATE t SET a = 1')",
            "returned ['UPDATE']",
            "connection.extract_statements('UPDATE t SET a = 1')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('UPDATE t SET a = 1')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "DELETE FROM t": [
            "connection.connect()",
            "connection.extract_statements('DELETE FROM t')",
            "returned ['DELETE']",
            "connection.extract_statements('DELETE FROM t')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('DELETE FROM t')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "CREATE TABLE u AS SELECT 1": [
            "connection.connect()",
            "connection.extract_statements('CREATE TABLE u AS SELECT 1')",
            "returned ['CREATE']",
            "connection.extract_statements('CREATE TABLE u AS SELECT 1')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('CREATE TABLE u AS SELECT 1')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "DROP TABLE t": [
            "connection.connect()",
            "connection.extract_statements('DROP TABLE t')",
            "returned ['DROP']",
            "connection.extract_statements('DROP TABLE t')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('DROP TABLE t')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "COPY (SELECT 1) TO 'out.csv'": [
            "connection.connect()",
            "connection.extract_statements(\"COPY (SELECT 1) TO 'out.csv'\")",
            "returned ['COPY']",
            "connection.extract_statements(\"COPY (SELECT 1) TO 'out.csv'\")",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements(\"COPY (SELECT 1) TO 'out.csv'\")",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "EXPORT DATABASE 'example_dir'": [
            "connection.connect()",
            "connection.extract_statements(\"EXPORT DATABASE 'example_dir'\")",
            "returned ['EXPORT']",
            "connection.extract_statements(\"EXPORT DATABASE 'example_dir'\")",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements(\"EXPORT DATABASE 'example_dir'\")",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "PRAGMA version": [
            "connection.connect()",
            "connection.extract_statements('PRAGMA version')",
            "returned ['PRAGMA']",
            "connection.extract_statements('PRAGMA version')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('PRAGMA version')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "CALL pragma_version()": [
            "connection.connect()",
            "connection.extract_statements('CALL pragma_version()')",
            "returned ['CALL']",
            "connection.extract_statements('CALL pragma_version()')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('CALL pragma_version()')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "EXPLAIN SELECT 1": [
            "connection.connect()",
            "connection.extract_statements('EXPLAIN SELECT 1')",
            "returned ['EXPLAIN']",
            "connection.extract_statements('EXPLAIN SELECT 1')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('EXPLAIN SELECT 1')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "ATTACH 'example.duckdb' AS example": [
            "connection.connect()",
            "connection.extract_statements(\"ATTACH 'example.duckdb' AS example\")",
            "returned ['ATTACH']",
            "connection.extract_statements(\"ATTACH 'example.duckdb' AS example\")",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements(\"ATTACH 'example.duckdb' AS example\")",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "DETACH example": [
            "connection.connect()",
            "connection.extract_statements('DETACH example')",
            "returned ['DETACH']",
            "connection.extract_statements('DETACH example')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('DETACH example')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "INSTALL httpfs": [
            "connection.connect()",
            "connection.extract_statements('INSTALL httpfs')",
            "returned ['LOAD']",
            "connection.extract_statements('INSTALL httpfs')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('INSTALL httpfs')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "LOAD httpfs": [
            "connection.connect()",
            "connection.extract_statements('LOAD httpfs')",
            "returned ['LOAD']",
            "connection.extract_statements('LOAD httpfs')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('LOAD httpfs')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "SET threads = 1": [
            "connection.connect()",
            "connection.extract_statements('SET threads = 1')",
            "returned ['SET']",
            "connection.extract_statements('SET threads = 1')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('SET threads = 1')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "BEGIN TRANSACTION": [
            "connection.connect()",
            "connection.extract_statements('BEGIN TRANSACTION')",
            "returned ['TRANSACTION']",
            "connection.extract_statements('BEGIN TRANSACTION')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('BEGIN TRANSACTION')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "SELEC 1": [
            "connection.connect()",
            "connection.extract_statements('SELEC 1')",
            (
                "raised AnalyticalError: parse failed under the hybrid policy: the SQL could not "
                "be parsed (ParserException)."
            ),
            "connection.extract_statements('SELEC 1')",
            (
                "raised AnalyticalError: parse failed under the hybrid policy: the SQL could not "
                "be parsed (ParserException)."
            ),
            "connection.connect()",
            "connection.extract_statements('SELEC 1')",
            (
                "raised AnalyticalError: parse failed under the hybrid policy: the SQL could not "
                "be parsed (ParserException)."
            ),
        ],
        "": [
            "connection.connect()",
            "connection.extract_statements('')",
            "returned []",
            "connection.extract_statements('')",
            (
                "raised AnalyticalError: query failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.connect()",
            "connection.extract_statements('')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "read-only refusals": [
            (
                "raised AnalyticalError: execute failed under the hybrid policy: the session is "
                "read-only."
            ),
            (
                "raised AnalyticalError: transaction failed under the hybrid policy: the session "
                "is read-only."
            ),
            "connection.connect()",
            "connection.register('rows', <arrow table>)",
            "returned None",
        ],
    },
    "statements": {
        "local inspection": [
            "connection.connect()",
            f"connection.execute({TABLES_SQL!r}, ['example_db', 'main'])",
            (
                "returned [{'table_name': 'facts', 'estimated_size': 2, 'column_count': 3}, "
                "{'table_name': 'tags', 'estimated_size': 0, 'column_count': 1}]"
            ),
            f"connection.execute({COLUMNS_SQL!r}, ['example_db', 'main', 'facts'])",
            "returned [['id', 'INTEGER'], ['label', 'VARCHAR']]",
            "connection.execute('SELECT 1', [])",
            (
                "returned {'keys': ['healthy', 'policy', 'round_trip_ms'], 'policy': 'local', "
                "'healthy': True}"
            ),
            "connection.execute('SELECT count(*) FROM empty', [])",
            "returned None",
            "connection.execute('SELECT 1', [])",
            "returned 1",
            "connection.execute('SELECT * FROM range(5) WHERE ? < ?', [1, 2])",
            (
                "returned {'policy': 'local', 'columns': ['range'], 'rows': [[0], [1], [2], [3], "
                "[4]]}"
            ),
            "connection.execute('CREATE TABLE facts (id INTEGER)', [])",
            "returned None",
            "connection.execute('INSERT INTO facts VALUES (?)', [7])",
            "returned None",
        ],
        "local explain": [
            "connection.connect()",
            "connection.extract_statements('SELECT * FROM facts WHERE id = ?')",
            (
                "returned \"ExecutionPlan(policy=<Policy.LOCAL: 'local'>, local_operators=(), "
                "remote_operators=(), basis='policy')\""
            ),
            "connection.extract_statements('INSERT INTO facts VALUES (1)')",
            (
                "raised AnalyticalError: explain failed under the local policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.extract_statements('SELECT 1; SELECT 2')",
            (
                "raised AnalyticalError: explain failed under the local policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "local arrow and stream": [
            "connection.connect()",
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 5 rows>'",
            "connection.extract_statements('SELECT * FROM range(5) WHERE ?')",
            "connection.sql('SELECT * FROM range(5) WHERE ?', params=[True])",
            "relation.to_arrow_table()",
            "returned '<arrow table of 5 rows>'",
            "connection.extract_statements('CREATE TABLE x (a INT)')",
            (
                "raised AnalyticalError: arrow failed under the local policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_reader(2)",
            "returned ['<batch of 2 rows>', '<batch of 2 rows>', '<batch of 1 rows>']",
            "connection.extract_statements('SELECT * FROM range(5) WHERE ?')",
            "connection.sql('SELECT * FROM range(5) WHERE ?', params=None)",
            "relation.to_arrow_reader(10000)",
            "returned ['<batch of 5 rows>']",
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_reader(1000000)",
            "returned ['<batch of 5 rows>']",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "connection.extract_statements('DELETE FROM facts')",
            (
                "raised AnalyticalError: stream failed under the local policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "local transactions": [
            "connection.connect()",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO facts VALUES (1)', [])",
            "connection.execute('COMMIT', [])",
            "returned 'committed'",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO facts VALUES (2)', [])",
            "connection.execute('ROLLBACK', [])",
            "raised RuntimeError: abort",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO conflict VALUES (3)', [])",
            "connection.execute('ROLLBACK', [])",
            (
                "raised AnalyticalError: execute failed under the local policy: a constraint was "
                "violated (ConstraintException)."
            ),
        ],
        "local local data and failures": [
            "connection.connect()",
            "connection.register('rows', <arrow table>)",
            "returned None",
            "connection.unregister('rows')",
            "returned None",
            "connection.execute('SELECT * FROM missing WHERE secret = ?', ['x'])",
            (
                "raised AnalyticalError: query failed under the local policy: a catalog object is "
                "missing or already exists (CatalogException)."
            ),
            "connection.execute('INSERT INTO conflict VALUES (1)', [])",
            (
                "raised AnalyticalError: execute failed under the local policy: a constraint was "
                "violated (ConstraintException)."
            ),
            "connection.execute('SELECT * FROM plan_limited', [])",
            (
                "raised AnalyticalError: query failed under the local policy: not available on "
                "this MotherDuck plan (Error)."
            ),
            "connection.close()",
            "returned None",
            "returned None",
        ],
        "remote inspection": [
            "connection.connect()",
            f"connection.execute({TABLES_SQL!r}, ['example_db', 'main'])",
            (
                "returned [{'table_name': 'facts', 'estimated_size': 2, 'column_count': 3}, "
                "{'table_name': 'tags', 'estimated_size': 0, 'column_count': 1}]"
            ),
            f"connection.execute({COLUMNS_SQL!r}, ['example_db', 'main', 'facts'])",
            "returned [['id', 'INTEGER'], ['label', 'VARCHAR']]",
            "connection.execute('SELECT 1', [])",
            (
                "returned {'keys': ['healthy', 'policy', 'round_trip_ms'], 'policy': 'remote', "
                "'healthy': True}"
            ),
            "connection.execute('SELECT count(*) FROM empty', [])",
            "returned None",
            "connection.execute('SELECT 1', [])",
            "returned 1",
            "connection.execute('SELECT * FROM range(5) WHERE ? < ?', [1, 2])",
            (
                "returned {'policy': 'remote', 'columns': ['range'], 'rows': [[0], [1], [2], [3], "
                "[4]]}"
            ),
            "connection.execute('CREATE TABLE facts (id INTEGER)', [])",
            "returned None",
            "connection.execute('INSERT INTO facts VALUES (?)', [7])",
            "returned None",
        ],
        "remote explain": [
            "connection.connect()",
            "connection.extract_statements('SELECT * FROM facts WHERE id = ?')",
            "connection.execute('EXPLAIN SELECT * FROM facts WHERE id = ?', [1])",
            (
                "returned \"ExecutionPlan(policy=<Policy.REMOTE: 'remote'>, "
                "local_operators=('Download Source', 'Hash Join'), remote_operators=('Hash Group "
                "By', 'Seq Scan'), basis='plan-markers')\""
            ),
            "connection.extract_statements('INSERT INTO facts VALUES (1)')",
            (
                "raised AnalyticalError: explain failed under the remote policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.extract_statements('SELECT 1; SELECT 2')",
            (
                "raised AnalyticalError: explain failed under the remote policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "remote arrow and stream": [
            "connection.connect()",
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 5 rows>'",
            "connection.extract_statements('SELECT * FROM range(5) WHERE ?')",
            "connection.sql('SELECT * FROM range(5) WHERE ?', params=[True])",
            "relation.to_arrow_table()",
            "returned '<arrow table of 5 rows>'",
            "connection.extract_statements('CREATE TABLE x (a INT)')",
            (
                "raised AnalyticalError: arrow failed under the remote policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_reader(2)",
            "returned ['<batch of 2 rows>', '<batch of 2 rows>', '<batch of 1 rows>']",
            "connection.extract_statements('SELECT * FROM range(5) WHERE ?')",
            "connection.sql('SELECT * FROM range(5) WHERE ?', params=None)",
            "relation.to_arrow_reader(10000)",
            "returned ['<batch of 5 rows>']",
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_reader(1000000)",
            "returned ['<batch of 5 rows>']",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "connection.extract_statements('DELETE FROM facts')",
            (
                "raised AnalyticalError: stream failed under the remote policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "remote transactions": [
            "connection.connect()",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO facts VALUES (1)', [])",
            "connection.execute('COMMIT', [])",
            "returned 'committed'",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO facts VALUES (2)', [])",
            "connection.execute('ROLLBACK', [])",
            "raised RuntimeError: abort",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO conflict VALUES (3)', [])",
            "connection.execute('ROLLBACK', [])",
            (
                "raised AnalyticalError: execute failed under the remote policy: a constraint was "
                "violated (ConstraintException)."
            ),
        ],
        "remote local data and failures": [
            (
                "raised AnalyticalError: register failed under the remote policy: remote queries "
                "cannot read local data."
            ),
            "connection.connect()",
            "connection.unregister('rows')",
            "returned None",
            "connection.execute('SELECT * FROM missing WHERE secret = ?', ['x'])",
            (
                "raised AnalyticalError: query failed under the remote policy: a catalog object "
                "is missing or already exists (CatalogException)."
            ),
            "connection.execute('INSERT INTO conflict VALUES (1)', [])",
            (
                "raised AnalyticalError: execute failed under the remote policy: a constraint was "
                "violated (ConstraintException)."
            ),
            "connection.execute('SELECT * FROM plan_limited', [])",
            (
                "raised AnalyticalError: query failed under the remote policy: not available on "
                "this MotherDuck plan (Error)."
            ),
            "connection.close()",
            "returned None",
            "returned None",
        ],
        "hybrid inspection": [
            "connection.connect()",
            f"connection.execute({TABLES_SQL!r}, ['example_db', 'main'])",
            (
                "returned [{'table_name': 'facts', 'estimated_size': 2, 'column_count': 3}, "
                "{'table_name': 'tags', 'estimated_size': 0, 'column_count': 1}]"
            ),
            f"connection.execute({COLUMNS_SQL!r}, ['example_db', 'main', 'facts'])",
            "returned [['id', 'INTEGER'], ['label', 'VARCHAR']]",
            "connection.execute('SELECT 1', [])",
            (
                "returned {'keys': ['healthy', 'policy', 'round_trip_ms'], 'policy': 'hybrid', "
                "'healthy': True}"
            ),
            "connection.execute('SELECT count(*) FROM empty', [])",
            "returned None",
            "connection.execute('SELECT 1', [])",
            "returned 1",
            "connection.execute('SELECT * FROM range(5) WHERE ? < ?', [1, 2])",
            (
                "returned {'policy': 'hybrid', 'columns': ['range'], 'rows': [[0], [1], [2], [3], "
                "[4]]}"
            ),
            "connection.execute('CREATE TABLE facts (id INTEGER)', [])",
            "returned None",
            "connection.execute('INSERT INTO facts VALUES (?)', [7])",
            "returned None",
        ],
        "hybrid explain": [
            "connection.connect()",
            "connection.extract_statements('SELECT * FROM facts WHERE id = ?')",
            "connection.execute('EXPLAIN SELECT * FROM facts WHERE id = ?', [1])",
            (
                "returned \"ExecutionPlan(policy=<Policy.HYBRID: 'hybrid'>, "
                "local_operators=('Download Source', 'Hash Join'), remote_operators=('Hash Group "
                "By', 'Seq Scan'), basis='plan-markers')\""
            ),
            "connection.extract_statements('INSERT INTO facts VALUES (1)')",
            (
                "raised AnalyticalError: explain failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.extract_statements('SELECT 1; SELECT 2')",
            (
                "raised AnalyticalError: explain failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "hybrid arrow and stream": [
            "connection.connect()",
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_table()",
            "returned '<arrow table of 5 rows>'",
            "connection.extract_statements('SELECT * FROM range(5) WHERE ?')",
            "connection.sql('SELECT * FROM range(5) WHERE ?', params=[True])",
            "relation.to_arrow_table()",
            "returned '<arrow table of 5 rows>'",
            "connection.extract_statements('CREATE TABLE x (a INT)')",
            (
                "raised AnalyticalError: arrow failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_reader(2)",
            "returned ['<batch of 2 rows>', '<batch of 2 rows>', '<batch of 1 rows>']",
            "connection.extract_statements('SELECT * FROM range(5) WHERE ?')",
            "connection.sql('SELECT * FROM range(5) WHERE ?', params=None)",
            "relation.to_arrow_reader(10000)",
            "returned ['<batch of 5 rows>']",
            "connection.extract_statements('SELECT * FROM range(5)')",
            "connection.sql('SELECT * FROM range(5)', params=None)",
            "relation.to_arrow_reader(1000000)",
            "returned ['<batch of 5 rows>']",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "raised ValueError: batch_size must be between 1 and 1000000.",
            "connection.extract_statements('DELETE FROM facts')",
            (
                "raised AnalyticalError: stream failed under the hybrid policy: only one SELECT "
                "statement is accepted."
            ),
        ],
        "hybrid transactions": [
            "connection.connect()",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO facts VALUES (1)', [])",
            "connection.execute('COMMIT', [])",
            "returned 'committed'",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO facts VALUES (2)', [])",
            "connection.execute('ROLLBACK', [])",
            "raised RuntimeError: abort",
            "connection.execute('BEGIN TRANSACTION', [])",
            "connection.execute('INSERT INTO conflict VALUES (3)', [])",
            "connection.execute('ROLLBACK', [])",
            (
                "raised AnalyticalError: execute failed under the hybrid policy: a constraint was "
                "violated (ConstraintException)."
            ),
        ],
        "hybrid local data and failures": [
            "connection.connect()",
            "connection.register('rows', <arrow table>)",
            "returned None",
            "connection.unregister('rows')",
            "returned None",
            "connection.execute('SELECT * FROM missing WHERE secret = ?', ['x'])",
            (
                "raised AnalyticalError: query failed under the hybrid policy: a catalog object "
                "is missing or already exists (CatalogException)."
            ),
            "connection.execute('INSERT INTO conflict VALUES (1)', [])",
            (
                "raised AnalyticalError: execute failed under the hybrid policy: a constraint was "
                "violated (ConstraintException)."
            ),
            "connection.execute('SELECT * FROM plan_limited', [])",
            (
                "raised AnalyticalError: query failed under the hybrid policy: not available on "
                "this MotherDuck plan (Error)."
            ),
            "connection.close()",
            "returned None",
            "returned None",
        ],
        "local guard before parsing": [
            (
                "raised AnalyticalError: query failed under the local policy: the local policy "
                "refuses MotherDuck references."
            ),
            (
                "raised AnalyticalError: query failed under the local policy: the local policy "
                "refuses MotherDuck references."
            ),
            (
                "raised AnalyticalError: query failed under the local policy: the local policy "
                "refuses MotherDuck references."
            ),
            "connection.connect()",
            "connection.extract_statements('SELECT 1; SELECT 2')",
            "returned ['SELECT', 'SELECT']",
        ],
        "connection failures": [
            "connection.connect()",
            (
                "raised AnalyticalError: connect failed under the local policy: unexpected error "
                "(ConnectionError)."
            ),
            "connection.connect()",
            (
                "raised AnalyticalError: connect failed under the local policy: unexpected error "
                "(ConnectionError)."
            ),
            "connection.connect()",
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
            "returned None",
            "connection.connect()",
            (
                "raised AnalyticalError: connect failed under the remote policy: unexpected error "
                "(ConnectionError)."
            ),
            "connection.connect()",
            (
                "raised AnalyticalError: connect failed under the remote policy: unexpected error "
                "(ConnectionError)."
            ),
            "connection.connect()",
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
            "returned None",
            "connection.connect()",
            (
                "raised AnalyticalError: connect failed under the hybrid policy: unexpected error "
                "(ConnectionError)."
            ),
            "connection.connect()",
            (
                "raised AnalyticalError: connect failed under the hybrid policy: unexpected error "
                "(ConnectionError)."
            ),
            "connection.connect()",
            "returned '<_Connection>'",
            "connection.close()",
            "returned None",
            "returned None",
        ],
    },
    "helpers": {
        "policies": [
            [
                "LOCAL",
                "local",
            ],
            [
                "REMOTE",
                "remote",
            ],
            [
                "HYBRID",
                "hybrid",
            ],
        ],
        "default policy": "local",
        "sanitise local CatalogException": [
            (
                "query failed under the local policy: a catalog object is missing or already "
                "exists (CatalogException)."
            ),
            "local",
            "query",
            "a catalog object is missing or already exists",
            "CatalogException",
        ],
        "sanitise local BinderException": [
            (
                "query failed under the local policy: binding failed (unknown name or type "
                "mismatch) (BinderException)."
            ),
            "local",
            "query",
            "binding failed (unknown name or type mismatch)",
            "BinderException",
        ],
        "sanitise local ParserException": [
            ("query failed under the local policy: the SQL could not be parsed (ParserException)."),
            "local",
            "query",
            "the SQL could not be parsed",
            "ParserException",
        ],
        "sanitise local ConstraintException": [
            (
                "query failed under the local policy: a constraint was violated "
                "(ConstraintException)."
            ),
            "local",
            "query",
            "a constraint was violated",
            "ConstraintException",
        ],
        "sanitise local PermissionException": [
            (
                "query failed under the local policy: the operation is not permitted under this "
                "policy (PermissionException)."
            ),
            "local",
            "query",
            "the operation is not permitted under this policy",
            "PermissionException",
        ],
        "sanitise local IOException": [
            "query failed under the local policy: network or I/O failure (IOException).",
            "local",
            "query",
            "network or I/O failure",
            "IOException",
        ],
        "sanitise local HTTPException": [
            "query failed under the local policy: network or I/O failure (HTTPException).",
            "local",
            "query",
            "network or I/O failure",
            "HTTPException",
        ],
        "sanitise local InvalidInputException": [
            (
                "query failed under the local policy: invalid input (authentication, settings or "
                "arguments) (InvalidInputException)."
            ),
            "local",
            "query",
            "invalid input (authentication, settings or arguments)",
            "InvalidInputException",
        ],
        "sanitise local ConversionException": [
            (
                "query failed under the local policy: a value could not be converted "
                "(ConversionException)."
            ),
            "local",
            "query",
            "a value could not be converted",
            "ConversionException",
        ],
        "sanitise local TransactionException": [
            (
                "query failed under the local policy: a transaction conflict occurred "
                "(TransactionException)."
            ),
            "local",
            "query",
            "a transaction conflict occurred",
            "TransactionException",
        ],
        "sanitise local OutOfMemoryException": [
            "query failed under the local policy: out of memory (OutOfMemoryException).",
            "local",
            "query",
            "out of memory",
            "OutOfMemoryException",
        ],
        "sanitise local InterruptException": [
            (
                "query failed under the local policy: the query was interrupted "
                "(InterruptException)."
            ),
            "local",
            "query",
            "the query was interrupted",
            "InterruptException",
        ],
        "sanitise local SomethingElse": [
            "query failed under the local policy: unexpected error (SomethingElse).",
            "local",
            "query",
            "unexpected error",
            "SomethingElse",
        ],
        "sanitise local ValueError": [
            "query failed under the local policy: unexpected error (ValueError).",
            "local",
            "query",
            "unexpected error",
            "ValueError",
        ],
        "sanitise remote CatalogException": [
            (
                "query failed under the remote policy: a catalog object is missing or already "
                "exists (CatalogException)."
            ),
            "remote",
            "query",
            "a catalog object is missing or already exists",
            "CatalogException",
        ],
        "sanitise remote BinderException": [
            (
                "query failed under the remote policy: binding failed (unknown name or type "
                "mismatch) (BinderException)."
            ),
            "remote",
            "query",
            "binding failed (unknown name or type mismatch)",
            "BinderException",
        ],
        "sanitise remote ParserException": [
            (
                "query failed under the remote policy: the SQL could not be parsed "
                "(ParserException)."
            ),
            "remote",
            "query",
            "the SQL could not be parsed",
            "ParserException",
        ],
        "sanitise remote ConstraintException": [
            (
                "query failed under the remote policy: a constraint was violated "
                "(ConstraintException)."
            ),
            "remote",
            "query",
            "a constraint was violated",
            "ConstraintException",
        ],
        "sanitise remote PermissionException": [
            (
                "query failed under the remote policy: the operation is not permitted under this "
                "policy (PermissionException)."
            ),
            "remote",
            "query",
            "the operation is not permitted under this policy",
            "PermissionException",
        ],
        "sanitise remote IOException": [
            "query failed under the remote policy: network or I/O failure (IOException).",
            "remote",
            "query",
            "network or I/O failure",
            "IOException",
        ],
        "sanitise remote HTTPException": [
            "query failed under the remote policy: network or I/O failure (HTTPException).",
            "remote",
            "query",
            "network or I/O failure",
            "HTTPException",
        ],
        "sanitise remote InvalidInputException": [
            (
                "query failed under the remote policy: invalid input (authentication, settings or "
                "arguments) (InvalidInputException)."
            ),
            "remote",
            "query",
            "invalid input (authentication, settings or arguments)",
            "InvalidInputException",
        ],
        "sanitise remote ConversionException": [
            (
                "query failed under the remote policy: a value could not be converted "
                "(ConversionException)."
            ),
            "remote",
            "query",
            "a value could not be converted",
            "ConversionException",
        ],
        "sanitise remote TransactionException": [
            (
                "query failed under the remote policy: a transaction conflict occurred "
                "(TransactionException)."
            ),
            "remote",
            "query",
            "a transaction conflict occurred",
            "TransactionException",
        ],
        "sanitise remote OutOfMemoryException": [
            "query failed under the remote policy: out of memory (OutOfMemoryException).",
            "remote",
            "query",
            "out of memory",
            "OutOfMemoryException",
        ],
        "sanitise remote InterruptException": [
            (
                "query failed under the remote policy: the query was interrupted "
                "(InterruptException)."
            ),
            "remote",
            "query",
            "the query was interrupted",
            "InterruptException",
        ],
        "sanitise remote SomethingElse": [
            "query failed under the remote policy: unexpected error (SomethingElse).",
            "remote",
            "query",
            "unexpected error",
            "SomethingElse",
        ],
        "sanitise remote ValueError": [
            "query failed under the remote policy: unexpected error (ValueError).",
            "remote",
            "query",
            "unexpected error",
            "ValueError",
        ],
        "sanitise hybrid CatalogException": [
            (
                "query failed under the hybrid policy: a catalog object is missing or already "
                "exists (CatalogException)."
            ),
            "hybrid",
            "query",
            "a catalog object is missing or already exists",
            "CatalogException",
        ],
        "sanitise hybrid BinderException": [
            (
                "query failed under the hybrid policy: binding failed (unknown name or type "
                "mismatch) (BinderException)."
            ),
            "hybrid",
            "query",
            "binding failed (unknown name or type mismatch)",
            "BinderException",
        ],
        "sanitise hybrid ParserException": [
            (
                "query failed under the hybrid policy: the SQL could not be parsed "
                "(ParserException)."
            ),
            "hybrid",
            "query",
            "the SQL could not be parsed",
            "ParserException",
        ],
        "sanitise hybrid ConstraintException": [
            (
                "query failed under the hybrid policy: a constraint was violated "
                "(ConstraintException)."
            ),
            "hybrid",
            "query",
            "a constraint was violated",
            "ConstraintException",
        ],
        "sanitise hybrid PermissionException": [
            (
                "query failed under the hybrid policy: the operation is not permitted under this "
                "policy (PermissionException)."
            ),
            "hybrid",
            "query",
            "the operation is not permitted under this policy",
            "PermissionException",
        ],
        "sanitise hybrid IOException": [
            "query failed under the hybrid policy: network or I/O failure (IOException).",
            "hybrid",
            "query",
            "network or I/O failure",
            "IOException",
        ],
        "sanitise hybrid HTTPException": [
            "query failed under the hybrid policy: network or I/O failure (HTTPException).",
            "hybrid",
            "query",
            "network or I/O failure",
            "HTTPException",
        ],
        "sanitise hybrid InvalidInputException": [
            (
                "query failed under the hybrid policy: invalid input (authentication, settings or "
                "arguments) (InvalidInputException)."
            ),
            "hybrid",
            "query",
            "invalid input (authentication, settings or arguments)",
            "InvalidInputException",
        ],
        "sanitise hybrid ConversionException": [
            (
                "query failed under the hybrid policy: a value could not be converted "
                "(ConversionException)."
            ),
            "hybrid",
            "query",
            "a value could not be converted",
            "ConversionException",
        ],
        "sanitise hybrid TransactionException": [
            (
                "query failed under the hybrid policy: a transaction conflict occurred "
                "(TransactionException)."
            ),
            "hybrid",
            "query",
            "a transaction conflict occurred",
            "TransactionException",
        ],
        "sanitise hybrid OutOfMemoryException": [
            "query failed under the hybrid policy: out of memory (OutOfMemoryException).",
            "hybrid",
            "query",
            "out of memory",
            "OutOfMemoryException",
        ],
        "sanitise hybrid InterruptException": [
            (
                "query failed under the hybrid policy: the query was interrupted "
                "(InterruptException)."
            ),
            "hybrid",
            "query",
            "the query was interrupted",
            "InterruptException",
        ],
        "sanitise hybrid SomethingElse": [
            "query failed under the hybrid policy: unexpected error (SomethingElse).",
            "hybrid",
            "query",
            "unexpected error",
            "SomethingElse",
        ],
        "sanitise hybrid ValueError": [
            "query failed under the hybrid policy: unexpected error (ValueError).",
            "hybrid",
            "query",
            "unexpected error",
            "ValueError",
        ],
        "sanitise phrase": (
            "query failed under the remote policy: not available on this MotherDuck plan "
            "(MDException)."
        ),
        "sanitise passes AnalyticalError through": True,
        "error without kind": "connect failed under the hybrid policy: fixed.",
        "quote 'plain'": '"plain"',
        "quote 'odd\"name'": '"odd""name"',
        "quote '\"\"'": '""""""',
        "quote 'with space'": '"with space"',
        "quote 'MixedCase'": '"MixedCase"',
        "quote 'ünï'": '"ünï"',
        "quote 'a.b'": '"a.b"',
        "quote '-'": '"-"',
        "quote 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'": (
            '"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"'
        ),
        "quote ''": "raised ValueError: Invalid identifier.",
        "quote 'a\\x00b'": "raised ValueError: Invalid identifier.",
        "plan 0 remote": [
            "local and remote",
            {
                "runs": "local and remote",
                "basis": "plan-markers",
                "local_operators": [
                    "Download Source",
                    "Hash Join",
                ],
                "remote_operators": [
                    "Hash Group By",
                    "Seq Scan",
                ],
            },
        ],
        "plan 0 hybrid": [
            "local and remote",
            {
                "runs": "local and remote",
                "basis": "plan-markers",
                "local_operators": [
                    "Download Source",
                    "Hash Join",
                ],
                "remote_operators": [
                    "Hash Group By",
                    "Seq Scan",
                ],
            },
        ],
        "plan 1 remote": [
            "remote",
            {
                "runs": "remote",
                "basis": "plan-markers",
                "local_operators": [],
                "remote_operators": [
                    "Seq Scan",
                ],
            },
        ],
        "plan 1 hybrid": [
            "remote",
            {
                "runs": "remote",
                "basis": "plan-markers",
                "local_operators": [],
                "remote_operators": [
                    "Seq Scan",
                ],
            },
        ],
        "plan 2 remote": [
            "local",
            {
                "runs": "local",
                "basis": "plan-markers",
                "local_operators": [
                    "Download Source",
                ],
                "remote_operators": [],
            },
        ],
        "plan 2 hybrid": [
            "local",
            {
                "runs": "local",
                "basis": "plan-markers",
                "local_operators": [
                    "Download Source",
                ],
                "remote_operators": [],
            },
        ],
        "plan 3 remote": [
            "unknown",
            {
                "runs": "unknown",
                "basis": "unknown",
                "local_operators": [],
                "remote_operators": [],
            },
        ],
        "plan 3 hybrid": [
            "unknown",
            {
                "runs": "unknown",
                "basis": "unknown",
                "local_operators": [],
                "remote_operators": [],
            },
        ],
        "plan 4 remote": [
            "unknown",
            {
                "runs": "unknown",
                "basis": "unknown",
                "local_operators": [],
                "remote_operators": [],
            },
        ],
        "plan 4 hybrid": [
            "unknown",
            {
                "runs": "unknown",
                "basis": "unknown",
                "local_operators": [],
                "remote_operators": [],
            },
        ],
        "plan 5 remote": [
            "local and remote",
            {
                "runs": "local and remote",
                "basis": "plan-markers",
                "local_operators": [
                    "Filter",
                ],
                "remote_operators": [
                    "hash_join_2",
                ],
            },
        ],
        "plan 5 hybrid": [
            "local and remote",
            {
                "runs": "local and remote",
                "basis": "plan-markers",
                "local_operators": [
                    "Filter",
                ],
                "remote_operators": [
                    "hash_join_2",
                ],
            },
        ],
        "plan 6 remote": [
            "unknown",
            {
                "runs": "unknown",
                "basis": "unknown",
                "local_operators": [],
                "remote_operators": [],
            },
        ],
        "plan 6 hybrid": [
            "unknown",
            {
                "runs": "unknown",
                "basis": "unknown",
                "local_operators": [],
                "remote_operators": [],
            },
        ],
        "runs policy () ()": "local",
        "runs policy ('Scan',) ()": "local",
        "runs policy () ('Scan',)": "local",
        "runs policy ('A',) ('B',)": "local",
        "runs plan-markers () ()": "local",
        "runs plan-markers ('Scan',) ()": "local",
        "runs plan-markers () ('Scan',)": "remote",
        "runs plan-markers ('A',) ('B',)": "local and remote",
        "runs unknown () ()": "unknown",
        "runs unknown ('Scan',) ()": "unknown",
        "runs unknown () ('Scan',)": "unknown",
        "runs unknown ('A',) ('B',)": "unknown",
    },
    "plans": {
        "LEDGER": "dpl_publications",
        "SOURCE_VIEW": "__dpl_source",
        "types": {
            "VARCHAR": "string",
            "SMALLINT": "int16",
            "INTEGER": "int32",
            "BIGINT": "int64",
            "DOUBLE": "float64",
            "BOOLEAN": "bool_",
            "DATE": "date32",
            "TIMESTAMP": "timestamp",
        },
        "ledger_ddl 'example_db' 'main'": LEDGER_DDL,
        "ledger_ddl 'odd\"db' 'sch ema'": (
            'CREATE TABLE IF NOT EXISTS "odd""db"."sch ema"."dpl_publications" '
            "(dataset_id VARCHAR NOT NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 "
            "VARCHAR NOT NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
            "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY KEY (dataset_id, "
            "parquet_sha256))"
        ),
        "ledger_ddl 'MixedCase' 'Main'": (
            'CREATE TABLE IF NOT EXISTS "MixedCase"."Main"."dpl_publications" (dataset_id '
            "VARCHAR NOT NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT NULL, "
            "content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, row_count BIGINT NOT "
            "NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY KEY (dataset_id, parquet_sha256))"
        ),
        "ledger_ddl '' 'main'": "raised ValueError: Invalid identifier.",
        "plan all types 'example_db' 'main'": {
            "table": TABLE,
            "qualified": '"example_db"."main"."example_units__0123456789ab"',
            "qualified ledger": '"example_db"."main"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": CREATE_SQL,
            "content_sha256": CONTENT_SHA256,
            "profile": [
                [
                    "region",
                    3,
                    "north",
                    "south",
                ],
                [
                    "year",
                    3,
                    2024,
                    2024,
                ],
                [
                    "quarter",
                    3,
                    1,
                    2,
                ],
                [
                    "units",
                    2,
                    80,
                    120,
                ],
                [
                    "share",
                    2,
                    0.25,
                    0.75,
                ],
                [
                    "final",
                    2,
                    False,
                    True,
                ],
                [
                    "day",
                    2,
                    "datetime.date(2024, 3, 31)",
                    "datetime.date(2024, 3, 31)",
                ],
                [
                    "loaded_at",
                    2,
                    "datetime.datetime(2024, 4, 1, 6, 30)",
                    "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "example_db",
                "schema": "main",
                "table": TABLE,
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan all types 'odd\"db' 'sch ema'": {
            "table": TABLE,
            "qualified": '"odd""db"."sch ema"."example_units__0123456789ab"',
            "qualified ledger": '"odd""db"."sch ema"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "odd""db"."sch ema"."example_units__0123456789ab" AS SELECT '
                'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS '
                '"year", CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) '
                'AS "units", CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) '
                'AS "final", CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) '
                'AS "loaded_at" FROM "__dpl_source"'
            ),
            "content_sha256": CONTENT_SHA256,
            "profile": [
                [
                    "region",
                    3,
                    "north",
                    "south",
                ],
                [
                    "year",
                    3,
                    2024,
                    2024,
                ],
                [
                    "quarter",
                    3,
                    1,
                    2,
                ],
                [
                    "units",
                    2,
                    80,
                    120,
                ],
                [
                    "share",
                    2,
                    0.25,
                    0.75,
                ],
                [
                    "final",
                    2,
                    False,
                    True,
                ],
                [
                    "day",
                    2,
                    "datetime.date(2024, 3, 31)",
                    "datetime.date(2024, 3, 31)",
                ],
                [
                    "loaded_at",
                    2,
                    "datetime.datetime(2024, 4, 1, 6, 30)",
                    "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": 'odd"db',
                "schema": "sch ema",
                "table": TABLE,
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan all types 'MixedCase' 'Main'": {
            "table": TABLE,
            "qualified": '"MixedCase"."Main"."example_units__0123456789ab"',
            "qualified ledger": '"MixedCase"."Main"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "MixedCase"."Main"."example_units__0123456789ab" AS SELECT '
                'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS '
                '"year", CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) '
                'AS "units", CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) '
                'AS "final", CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) '
                'AS "loaded_at" FROM "__dpl_source"'
            ),
            "content_sha256": CONTENT_SHA256,
            "profile": [
                [
                    "region",
                    3,
                    "north",
                    "south",
                ],
                [
                    "year",
                    3,
                    2024,
                    2024,
                ],
                [
                    "quarter",
                    3,
                    1,
                    2,
                ],
                [
                    "units",
                    2,
                    80,
                    120,
                ],
                [
                    "share",
                    2,
                    0.25,
                    0.75,
                ],
                [
                    "final",
                    2,
                    False,
                    True,
                ],
                [
                    "day",
                    2,
                    "datetime.date(2024, 3, 31)",
                    "datetime.date(2024, 3, 31)",
                ],
                [
                    "loaded_at",
                    2,
                    "datetime.datetime(2024, 4, 1, 6, 30)",
                    "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "MixedCase",
                "schema": "Main",
                "table": TABLE,
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan all types '' 'main'": {
            "table": TABLE,
            "qualified": "raised ValueError: Invalid identifier.",
            "qualified ledger": "raised ValueError: Invalid identifier.",
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": "raised ValueError: Invalid identifier.",
            "content_sha256": CONTENT_SHA256,
            "profile": [
                [
                    "region",
                    3,
                    "north",
                    "south",
                ],
                [
                    "year",
                    3,
                    2024,
                    2024,
                ],
                [
                    "quarter",
                    3,
                    1,
                    2,
                ],
                [
                    "units",
                    2,
                    80,
                    120,
                ],
                [
                    "share",
                    2,
                    0.25,
                    0.75,
                ],
                [
                    "final",
                    2,
                    False,
                    True,
                ],
                [
                    "day",
                    2,
                    "datetime.date(2024, 3, 31)",
                    "datetime.date(2024, 3, 31)",
                ],
                [
                    "loaded_at",
                    2,
                    "datetime.datetime(2024, 4, 1, 6, 30)",
                    "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "",
                "schema": "main",
                "table": TABLE,
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan other pin 'example_db' 'main'": {
            "table": "example_units__ffffffffffff",
            "qualified": '"example_db"."main"."example_units__ffffffffffff"',
            "qualified ledger": '"example_db"."main"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "example_db"."main"."example_units__ffffffffffff" AS SELECT '
                'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS '
                '"year", CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) '
                'AS "units", CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) '
                'AS "final", CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) '
                'AS "loaded_at" FROM "__dpl_source"'
            ),
            "content_sha256": CONTENT_SHA256,
            "profile": [
                [
                    "region",
                    3,
                    "north",
                    "south",
                ],
                [
                    "year",
                    3,
                    2024,
                    2024,
                ],
                [
                    "quarter",
                    3,
                    1,
                    2,
                ],
                [
                    "units",
                    2,
                    80,
                    120,
                ],
                [
                    "share",
                    2,
                    0.25,
                    0.75,
                ],
                [
                    "final",
                    2,
                    False,
                    True,
                ],
                [
                    "day",
                    2,
                    "datetime.date(2024, 3, 31)",
                    "datetime.date(2024, 3, 31)",
                ],
                [
                    "loaded_at",
                    2,
                    "datetime.datetime(2024, 4, 1, 6, 30)",
                    "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": (
                    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                ),
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "example_db",
                "schema": "main",
                "table": "example_units__ffffffffffff",
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan other pin 'odd\"db' 'sch ema'": {
            "table": "example_units__ffffffffffff",
            "qualified": '"odd""db"."sch ema"."example_units__ffffffffffff"',
            "qualified ledger": '"odd""db"."sch ema"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "odd""db"."sch ema"."example_units__ffffffffffff" AS SELECT '
                'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS '
                '"year", CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) '
                'AS "units", CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) '
                'AS "final", CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) '
                'AS "loaded_at" FROM "__dpl_source"'
            ),
            "content_sha256": CONTENT_SHA256,
            "profile": [
                [
                    "region",
                    3,
                    "north",
                    "south",
                ],
                [
                    "year",
                    3,
                    2024,
                    2024,
                ],
                [
                    "quarter",
                    3,
                    1,
                    2,
                ],
                [
                    "units",
                    2,
                    80,
                    120,
                ],
                [
                    "share",
                    2,
                    0.25,
                    0.75,
                ],
                [
                    "final",
                    2,
                    False,
                    True,
                ],
                [
                    "day",
                    2,
                    "datetime.date(2024, 3, 31)",
                    "datetime.date(2024, 3, 31)",
                ],
                [
                    "loaded_at",
                    2,
                    "datetime.datetime(2024, 4, 1, 6, 30)",
                    "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": (
                    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                ),
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": 'odd"db',
                "schema": "sch ema",
                "table": "example_units__ffffffffffff",
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan other pin 'MixedCase' 'Main'": {
            "table": "example_units__ffffffffffff",
            "qualified": '"MixedCase"."Main"."example_units__ffffffffffff"',
            "qualified ledger": '"MixedCase"."Main"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "MixedCase"."Main"."example_units__ffffffffffff" AS SELECT '
                'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS '
                '"year", CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) '
                'AS "units", CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) '
                'AS "final", CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) '
                'AS "loaded_at" FROM "__dpl_source"'
            ),
            "content_sha256": CONTENT_SHA256,
            "profile": [
                [
                    "region",
                    3,
                    "north",
                    "south",
                ],
                [
                    "year",
                    3,
                    2024,
                    2024,
                ],
                [
                    "quarter",
                    3,
                    1,
                    2,
                ],
                [
                    "units",
                    2,
                    80,
                    120,
                ],
                [
                    "share",
                    2,
                    0.25,
                    0.75,
                ],
                [
                    "final",
                    2,
                    False,
                    True,
                ],
                [
                    "day",
                    2,
                    "datetime.date(2024, 3, 31)",
                    "datetime.date(2024, 3, 31)",
                ],
                [
                    "loaded_at",
                    2,
                    "datetime.datetime(2024, 4, 1, 6, 30)",
                    "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": (
                    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                ),
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "MixedCase",
                "schema": "Main",
                "table": "example_units__ffffffffffff",
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan other pin '' 'main'": {
            "table": "example_units__ffffffffffff",
            "qualified": "raised ValueError: Invalid identifier.",
            "qualified ledger": "raised ValueError: Invalid identifier.",
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": "raised ValueError: Invalid identifier.",
            "content_sha256": CONTENT_SHA256,
            "profile": [
                [
                    "region",
                    3,
                    "north",
                    "south",
                ],
                [
                    "year",
                    3,
                    2024,
                    2024,
                ],
                [
                    "quarter",
                    3,
                    1,
                    2,
                ],
                [
                    "units",
                    2,
                    80,
                    120,
                ],
                [
                    "share",
                    2,
                    0.25,
                    0.75,
                ],
                [
                    "final",
                    2,
                    False,
                    True,
                ],
                [
                    "day",
                    2,
                    "datetime.date(2024, 3, 31)",
                    "datetime.date(2024, 3, 31)",
                ],
                [
                    "loaded_at",
                    2,
                    "datetime.datetime(2024, 4, 1, 6, 30)",
                    "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": (
                    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                ),
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "",
                "schema": "main",
                "table": "example_units__ffffffffffff",
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan one column 'example_db' 'main'": {
            "table": "t__0123456789ab",
            "qualified": '"example_db"."main"."t__0123456789ab"',
            "qualified ledger": '"example_db"."main"."dpl_publications"',
            "columns": [
                [
                    "id",
                    "BIGINT",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "example_db"."main"."t__0123456789ab" AS SELECT CAST("id" '
                'AS BIGINT) AS "id" FROM "__dpl_source"'
            ),
            "content_sha256": "8ad6e806a2516454c9db62d4db33e7cab7079ca9b90a1c59e35e795090e357d9",
            "profile": [
                [
                    "id",
                    3,
                    1,
                    3,
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": (
                    "8ad6e806a2516454c9db62d4db33e7cab7079ca9b90a1c59e35e795090e357d9"
                ),
                "rows": 3,
                "database": "example_db",
                "schema": "main",
                "table": "t__0123456789ab",
                "key": [
                    "id",
                ],
                "columns": [
                    "id BIGINT",
                ],
            },
        },
        "plan one column 'odd\"db' 'sch ema'": {
            "table": "t__0123456789ab",
            "qualified": '"odd""db"."sch ema"."t__0123456789ab"',
            "qualified ledger": '"odd""db"."sch ema"."dpl_publications"',
            "columns": [
                [
                    "id",
                    "BIGINT",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "odd""db"."sch ema"."t__0123456789ab" AS SELECT CAST("id" '
                'AS BIGINT) AS "id" FROM "__dpl_source"'
            ),
            "content_sha256": "8ad6e806a2516454c9db62d4db33e7cab7079ca9b90a1c59e35e795090e357d9",
            "profile": [
                [
                    "id",
                    3,
                    1,
                    3,
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": (
                    "8ad6e806a2516454c9db62d4db33e7cab7079ca9b90a1c59e35e795090e357d9"
                ),
                "rows": 3,
                "database": 'odd"db',
                "schema": "sch ema",
                "table": "t__0123456789ab",
                "key": [
                    "id",
                ],
                "columns": [
                    "id BIGINT",
                ],
            },
        },
        "plan one column 'MixedCase' 'Main'": {
            "table": "t__0123456789ab",
            "qualified": '"MixedCase"."Main"."t__0123456789ab"',
            "qualified ledger": '"MixedCase"."Main"."dpl_publications"',
            "columns": [
                [
                    "id",
                    "BIGINT",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "MixedCase"."Main"."t__0123456789ab" AS SELECT CAST("id" AS '
                'BIGINT) AS "id" FROM "__dpl_source"'
            ),
            "content_sha256": "8ad6e806a2516454c9db62d4db33e7cab7079ca9b90a1c59e35e795090e357d9",
            "profile": [
                [
                    "id",
                    3,
                    1,
                    3,
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": (
                    "8ad6e806a2516454c9db62d4db33e7cab7079ca9b90a1c59e35e795090e357d9"
                ),
                "rows": 3,
                "database": "MixedCase",
                "schema": "Main",
                "table": "t__0123456789ab",
                "key": [
                    "id",
                ],
                "columns": [
                    "id BIGINT",
                ],
            },
        },
        "plan one column '' 'main'": {
            "table": "t__0123456789ab",
            "qualified": "raised ValueError: Invalid identifier.",
            "qualified ledger": "raised ValueError: Invalid identifier.",
            "columns": [
                [
                    "id",
                    "BIGINT",
                ],
            ],
            "create_sql": "raised ValueError: Invalid identifier.",
            "content_sha256": "8ad6e806a2516454c9db62d4db33e7cab7079ca9b90a1c59e35e795090e357d9",
            "profile": [
                [
                    "id",
                    3,
                    1,
                    3,
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": (
                    "8ad6e806a2516454c9db62d4db33e7cab7079ca9b90a1c59e35e795090e357d9"
                ),
                "rows": 3,
                "database": "",
                "schema": "main",
                "table": "t__0123456789ab",
                "key": [
                    "id",
                ],
                "columns": [
                    "id BIGINT",
                ],
            },
        },
        "plan empty 'example_db' 'main'": {
            "table": "empty_table__0123456789ab",
            "qualified": '"example_db"."main"."empty_table__0123456789ab"',
            "qualified ledger": '"example_db"."main"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "example_db"."main"."empty_table__0123456789ab" AS SELECT '
                'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS '
                '"year", CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) '
                'AS "units", CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) '
                'AS "final", CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) '
                'AS "loaded_at" FROM "__dpl_source"'
            ),
            "content_sha256": "ac5cc1d77c8e5b9c0ede12316521585c7c51c66764ab685011c1e9e9e6976b01",
            "profile": [
                [
                    "region",
                    0,
                    None,
                    None,
                ],
                [
                    "year",
                    0,
                    None,
                    None,
                ],
                [
                    "quarter",
                    0,
                    None,
                    None,
                ],
                [
                    "units",
                    0,
                    None,
                    None,
                ],
                [
                    "share",
                    0,
                    None,
                    None,
                ],
                [
                    "final",
                    0,
                    None,
                    None,
                ],
                [
                    "day",
                    0,
                    None,
                    None,
                ],
                [
                    "loaded_at",
                    0,
                    None,
                    None,
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": (
                    "ac5cc1d77c8e5b9c0ede12316521585c7c51c66764ab685011c1e9e9e6976b01"
                ),
                "rows": 0,
                "database": "example_db",
                "schema": "main",
                "table": "empty_table__0123456789ab",
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan empty 'odd\"db' 'sch ema'": {
            "table": "empty_table__0123456789ab",
            "qualified": '"odd""db"."sch ema"."empty_table__0123456789ab"',
            "qualified ledger": '"odd""db"."sch ema"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "odd""db"."sch ema"."empty_table__0123456789ab" AS SELECT '
                'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS '
                '"year", CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) '
                'AS "units", CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) '
                'AS "final", CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) '
                'AS "loaded_at" FROM "__dpl_source"'
            ),
            "content_sha256": "ac5cc1d77c8e5b9c0ede12316521585c7c51c66764ab685011c1e9e9e6976b01",
            "profile": [
                [
                    "region",
                    0,
                    None,
                    None,
                ],
                [
                    "year",
                    0,
                    None,
                    None,
                ],
                [
                    "quarter",
                    0,
                    None,
                    None,
                ],
                [
                    "units",
                    0,
                    None,
                    None,
                ],
                [
                    "share",
                    0,
                    None,
                    None,
                ],
                [
                    "final",
                    0,
                    None,
                    None,
                ],
                [
                    "day",
                    0,
                    None,
                    None,
                ],
                [
                    "loaded_at",
                    0,
                    None,
                    None,
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": (
                    "ac5cc1d77c8e5b9c0ede12316521585c7c51c66764ab685011c1e9e9e6976b01"
                ),
                "rows": 0,
                "database": 'odd"db',
                "schema": "sch ema",
                "table": "empty_table__0123456789ab",
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan empty 'MixedCase' 'Main'": {
            "table": "empty_table__0123456789ab",
            "qualified": '"MixedCase"."Main"."empty_table__0123456789ab"',
            "qualified ledger": '"MixedCase"."Main"."dpl_publications"',
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": (
                'CREATE TABLE "MixedCase"."Main"."empty_table__0123456789ab" AS SELECT '
                'CAST("region" AS VARCHAR) AS "region", CAST("year" AS SMALLINT) AS '
                '"year", CAST("quarter" AS INTEGER) AS "quarter", CAST("units" AS BIGINT) '
                'AS "units", CAST("share" AS DOUBLE) AS "share", CAST("final" AS BOOLEAN) '
                'AS "final", CAST("day" AS DATE) AS "day", CAST("loaded_at" AS TIMESTAMP) '
                'AS "loaded_at" FROM "__dpl_source"'
            ),
            "content_sha256": "ac5cc1d77c8e5b9c0ede12316521585c7c51c66764ab685011c1e9e9e6976b01",
            "profile": [
                [
                    "region",
                    0,
                    None,
                    None,
                ],
                [
                    "year",
                    0,
                    None,
                    None,
                ],
                [
                    "quarter",
                    0,
                    None,
                    None,
                ],
                [
                    "units",
                    0,
                    None,
                    None,
                ],
                [
                    "share",
                    0,
                    None,
                    None,
                ],
                [
                    "final",
                    0,
                    None,
                    None,
                ],
                [
                    "day",
                    0,
                    None,
                    None,
                ],
                [
                    "loaded_at",
                    0,
                    None,
                    None,
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": (
                    "ac5cc1d77c8e5b9c0ede12316521585c7c51c66764ab685011c1e9e9e6976b01"
                ),
                "rows": 0,
                "database": "MixedCase",
                "schema": "Main",
                "table": "empty_table__0123456789ab",
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "plan empty '' 'main'": {
            "table": "empty_table__0123456789ab",
            "qualified": "raised ValueError: Invalid identifier.",
            "qualified ledger": "raised ValueError: Invalid identifier.",
            "columns": [
                [
                    "region",
                    "VARCHAR",
                ],
                [
                    "year",
                    "SMALLINT",
                ],
                [
                    "quarter",
                    "INTEGER",
                ],
                [
                    "units",
                    "BIGINT",
                ],
                [
                    "share",
                    "DOUBLE",
                ],
                [
                    "final",
                    "BOOLEAN",
                ],
                [
                    "day",
                    "DATE",
                ],
                [
                    "loaded_at",
                    "TIMESTAMP",
                ],
            ],
            "create_sql": "raised ValueError: Invalid identifier.",
            "content_sha256": "ac5cc1d77c8e5b9c0ede12316521585c7c51c66764ab685011c1e9e9e6976b01",
            "profile": [
                [
                    "region",
                    0,
                    None,
                    None,
                ],
                [
                    "year",
                    0,
                    None,
                    None,
                ],
                [
                    "quarter",
                    0,
                    None,
                    None,
                ],
                [
                    "units",
                    0,
                    None,
                    None,
                ],
                [
                    "share",
                    0,
                    None,
                    None,
                ],
                [
                    "final",
                    0,
                    None,
                    None,
                ],
                [
                    "day",
                    0,
                    None,
                    None,
                ],
                [
                    "loaded_at",
                    0,
                    None,
                    None,
                ],
            ],
            "describe": {
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": (
                    "ac5cc1d77c8e5b9c0ede12316521585c7c51c66764ab685011c1e9e9e6976b01"
                ),
                "rows": 0,
                "database": "",
                "schema": "main",
                "table": "empty_table__0123456789ab",
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
            },
        },
        "refused unmapped type": (
            "raised PublicationError: No MotherDuck mapping for column loaded_at (TIMESTAMPTZ)."
        ),
        "refused decimal": (
            "raised PublicationError: No MotherDuck mapping for column amount (DECIMAL(10,2))."
        ),
        "refused duplicate keys": "raised PublicationError: The source has duplicate keys.",
        "refused null key": "raised PublicationError: A key column holds NULL.",
    },
    "arrow calls": {
        "all types": [
            "import_module('pyarrow')",
            "pa.string()",
            "pa.array(['north', 'south', 'north'], type=pa.string())",
            "pa.int16()",
            "pa.array([2024, 2024, 2024], type=pa.int16())",
            "pa.int32()",
            "pa.array([1, 1, 2], type=pa.int32())",
            "pa.int64()",
            "pa.array([120, 80, None], type=pa.int64())",
            "pa.float64()",
            "pa.array([0.25, 0.75, None], type=pa.float64())",
            "pa.bool_()",
            "pa.array([True, False, None], type=pa.bool_())",
            "pa.date32()",
            (
                "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                "type=pa.date32())"
            ),
            "pa.timestamp('us')",
            (
                "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, 1, 6, "
                "30, 15), None], type=pa.timestamp('us'))"
            ),
            (
                "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of 3>, "
                "<array of 3>, <array of 3>, <array of 3>, <array of 3>], names=['region', "
                "'year', 'quarter', 'units', 'share', 'final', 'day', 'loaded_at'])"
            ),
            "returned '<arrow table>'",
        ],
        "empty": [
            "import_module('pyarrow')",
            "pa.string()",
            "pa.array([], type=pa.string())",
            "pa.int16()",
            "pa.array([], type=pa.int16())",
            "pa.int32()",
            "pa.array([], type=pa.int32())",
            "pa.int64()",
            "pa.array([], type=pa.int64())",
            "pa.float64()",
            "pa.array([], type=pa.float64())",
            "pa.bool_()",
            "pa.array([], type=pa.bool_())",
            "pa.date32()",
            "pa.array([], type=pa.date32())",
            "pa.timestamp('us')",
            "pa.array([], type=pa.timestamp('us'))",
            (
                "pa.Table.from_arrays([<array of 0>, <array of 0>, <array of 0>, <array of 0>, "
                "<array of 0>, <array of 0>, <array of 0>, <array of 0>], names=['region', "
                "'year', 'quarter', 'units', 'share', 'final', 'day', 'loaded_at'])"
            ),
            "returned '<arrow table>'",
        ],
        "unmapped": [
            "import_module('pyarrow')",
            "pa.int32()",
            "pa.array(['north', 'south', 'north'], type=pa.int32())",
            "raised PublicationError: No Arrow mapping for column amount (DECIMAL(10,2)).",
        ],
        "plan": [
            "import_module('pyarrow')",
            "pa.string()",
            "pa.array(['north', 'south', 'north'], type=pa.string())",
            "pa.int16()",
            "pa.array([2024, 2024, 2024], type=pa.int16())",
            "pa.int32()",
            "pa.array([1, 1, 2], type=pa.int32())",
            "pa.int64()",
            "pa.array([120, 80, None], type=pa.int64())",
            "pa.float64()",
            "pa.array([0.25, 0.75, None], type=pa.float64())",
            "pa.bool_()",
            "pa.array([True, False, None], type=pa.bool_())",
            "pa.date32()",
            (
                "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                "type=pa.date32())"
            ),
            "pa.timestamp('us')",
            (
                "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, 1, 6, "
                "30, 15), None], type=pa.timestamp('us'))"
            ),
            (
                "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of 3>, "
                "<array of 3>, <array of 3>, <array of 3>, <array of 3>], names=['region', "
                "'year', 'quarter', 'units', 'share', 'final', 'day', 'loaded_at'])"
            ),
            "returned '<arrow table>'",
        ],
    },
    "arrow tables": {
        "all types": {
            "schema": (
                "region: string\nyear: int16\nquarter: int32\nunits: int64\nshare: double\nfinal: "
                "bool\nday: date32[day]\nloaded_at: timestamp[us]"
            ),
            "rows": [
                {
                    "region": "north",
                    "year": 2024,
                    "quarter": 1,
                    "units": 120,
                    "share": 0.25,
                    "final": True,
                    "day": "datetime.date(2024, 3, 31)",
                    "loaded_at": "datetime.datetime(2024, 4, 1, 6, 30)",
                },
                {
                    "region": "south",
                    "year": 2024,
                    "quarter": 1,
                    "units": 80,
                    "share": 0.75,
                    "final": False,
                    "day": "datetime.date(2024, 3, 31)",
                    "loaded_at": "datetime.datetime(2024, 4, 1, 6, 30, 15)",
                },
                {
                    "region": "north",
                    "year": 2024,
                    "quarter": 2,
                    "units": None,
                    "share": None,
                    "final": None,
                    "day": None,
                    "loaded_at": None,
                },
            ],
            "num_rows": 3,
        },
        "empty": {
            "schema": (
                "region: string\nyear: int16\nquarter: int32\nunits: int64\nshare: double\nfinal: "
                "bool\nday: date32[day]\nloaded_at: timestamp[us]"
            ),
            "rows": [],
            "num_rows": 0,
        },
    },
    "publications": {
        "published": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                "import_module('pyarrow')",
                "pa.string()",
                "pa.array(['north', 'south', 'north'], type=pa.string())",
                "pa.int16()",
                "pa.array([2024, 2024, 2024], type=pa.int16())",
                "pa.int32()",
                "pa.array([1, 1, 2], type=pa.int32())",
                "pa.int64()",
                "pa.array([120, 80, None], type=pa.int64())",
                "pa.float64()",
                "pa.array([0.25, 0.75, None], type=pa.float64())",
                "pa.bool_()",
                "pa.array([True, False, None], type=pa.bool_())",
                "pa.date32()",
                (
                    "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                    "type=pa.date32())"
                ),
                "pa.timestamp('us')",
                (
                    "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, "
                    "1, 6, 30, 15), None], type=pa.timestamp('us'))"
                ),
                (
                    "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of "
                    "3>, <array of 3>, <array of 3>, <array of 3>, <array of 3>], "
                    "names=['region', 'year', 'quarter', 'units', 'share', 'final', 'day', "
                    "'loaded_at'])"
                ),
                "writer.register('__dpl_source', <arrow table>)",
                f"writer.execute({CREATE_SQL!r}, [])",
                "writer.unregister('__dpl_source')",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
                f"reader.execute({PROFILE_SQL!r}, [])",
                f"reader.execute({ROWS_SQL!r}, [])",
                (
                    f"writer.execute({INSERT_SQL!r}, ['example.units', {PARQUET!r}, {CATALOG!r}, "
                    f"{CONTENT_SHA256!r}, {TABLE!r}, 3, '2026-12-07T10:00:01'])"
                ),
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
            ],
            "outcome": {
                "status": "published",
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "example_db",
                "schema": "main",
                "table": TABLE,
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
                "gates": {
                    "schema": "passed",
                    "row-count": "passed",
                    "key-uniqueness": "passed",
                    "column-profile": "passed",
                    "content-sha256": "passed",
                    "ledger": "passed",
                },
                "started_at": "2026-12-07T10:00:00+00:00",
                "finished_at": "2026-12-07T10:00:02+00:00",
            },
            "ledger": [
                [
                    "example.units",
                    PARQUET,
                    CATALOG,
                    CONTENT_SHA256,
                    TABLE,
                    3,
                    "2026-12-07T10:00:01",
                ],
            ],
        },
        "reused": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
                f"reader.execute({PROFILE_SQL!r}, [])",
                f"reader.execute({ROWS_SQL!r}, [])",
            ],
            "outcome": {
                "status": "reused",
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "example_db",
                "schema": "main",
                "table": TABLE,
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
                "gates": {
                    "schema": "passed",
                    "row-count": "passed",
                    "key-uniqueness": "passed",
                    "column-profile": "passed",
                    "content-sha256": "passed",
                },
                "started_at": "2026-12-07T10:00:00+00:00",
                "finished_at": "2026-12-07T10:00:01+00:00",
            },
            "ledger": [
                [
                    "example.units",
                    PARQUET,
                    CATALOG,
                    CONTENT_SHA256,
                    TABLE,
                    3,
                    "2026-12-01 09:00:00",
                ],
            ],
        },
        "recovered": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
                f"reader.execute({PROFILE_SQL!r}, [])",
                f"reader.execute({ROWS_SQL!r}, [])",
                (
                    f"writer.execute({INSERT_SQL!r}, ['example.units', {PARQUET!r}, {CATALOG!r}, "
                    f"{CONTENT_SHA256!r}, {TABLE!r}, 3, '2026-12-07T10:00:01'])"
                ),
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
            ],
            "outcome": {
                "status": "recovered",
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "example_db",
                "schema": "main",
                "table": TABLE,
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
                "gates": {
                    "schema": "passed",
                    "row-count": "passed",
                    "key-uniqueness": "passed",
                    "column-profile": "passed",
                    "content-sha256": "passed",
                    "ledger": "passed",
                },
                "started_at": "2026-12-07T10:00:00+00:00",
                "finished_at": "2026-12-07T10:00:02+00:00",
            },
            "ledger": [
                [
                    "example.units",
                    PARQUET,
                    CATALOG,
                    CONTENT_SHA256,
                    TABLE,
                    3,
                    "2026-12-07T10:00:01",
                ],
            ],
        },
        "recovered after a failed acceptance": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
                f"reader.execute({PROFILE_SQL!r}, [])",
                f"reader.execute({ROWS_SQL!r}, [])",
                (
                    f"writer.execute({INSERT_SQL!r}, ['example.units', {PARQUET!r}, {CATALOG!r}, "
                    f"{CONTENT_SHA256!r}, {TABLE!r}, 3, '2026-12-07T10:00:01'])"
                ),
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
            ],
            "outcome": {
                "status": "recovered",
                "dataset_id": "example.units",
                "catalog_sha256": CATALOG,
                "parquet_sha256": PARQUET,
                "content_sha256": CONTENT_SHA256,
                "rows": 3,
                "database": "example_db",
                "schema": "main",
                "table": TABLE,
                "key": [
                    "region",
                    "year",
                    "quarter",
                ],
                "columns": [
                    "region VARCHAR",
                    "year SMALLINT",
                    "quarter INTEGER",
                    "units BIGINT",
                    "share DOUBLE",
                    "final BOOLEAN",
                    "day DATE",
                    "loaded_at TIMESTAMP",
                ],
                "gates": {
                    "schema": "passed",
                    "row-count": "passed",
                    "key-uniqueness": "passed",
                    "column-profile": "passed",
                    "content-sha256": "passed",
                    "ledger": "passed",
                },
                "started_at": "2026-12-07T10:00:00+00:00",
                "finished_at": "2026-12-07T10:00:02+00:00",
            },
            "ledger": [
                [
                    "example.units",
                    PARQUET,
                    CATALOG,
                    CONTENT_SHA256,
                    TABLE,
                    3,
                    "2026-12-07T10:00:01",
                ],
            ],
        },
        "wrong database": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
            ],
            "outcome": (
                "raised PublicationError: The writing session is not attached to the target "
                "database."
            ),
            "ledger": [],
        },
        "ledger records other content": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
            ],
            "outcome": (
                "raised PublicationError: The ledger records different content for this Parquet "
                "pin."
            ),
            "ledger": [
                [
                    "example.units",
                    PARQUET,
                    CATALOG,
                    "0000000000000000000000000000000000000000000000000000000000000000",
                    TABLE,
                    3,
                    "2026-12-01 09:00:00",
                ],
            ],
        },
        "ledger records another table": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
            ],
            "outcome": (
                "raised PublicationError: The ledger records different content for this Parquet "
                "pin."
            ),
            "ledger": [
                [
                    "example.units",
                    PARQUET,
                    CATALOG,
                    CONTENT_SHA256,
                    "example_units__000000000000",
                    3,
                    "2026-12-01 09:00:00",
                ],
            ],
        },
        "create fails": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                "import_module('pyarrow')",
                "pa.string()",
                "pa.array(['north', 'south', 'north'], type=pa.string())",
                "pa.int16()",
                "pa.array([2024, 2024, 2024], type=pa.int16())",
                "pa.int32()",
                "pa.array([1, 1, 2], type=pa.int32())",
                "pa.int64()",
                "pa.array([120, 80, None], type=pa.int64())",
                "pa.float64()",
                "pa.array([0.25, 0.75, None], type=pa.float64())",
                "pa.bool_()",
                "pa.array([True, False, None], type=pa.bool_())",
                "pa.date32()",
                (
                    "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                    "type=pa.date32())"
                ),
                "pa.timestamp('us')",
                (
                    "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, "
                    "1, 6, 30, 15), None], type=pa.timestamp('us'))"
                ),
                (
                    "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of "
                    "3>, <array of 3>, <array of 3>, <array of 3>, <array of 3>], "
                    "names=['region', 'year', 'quarter', 'units', 'share', 'final', 'day', "
                    "'loaded_at'])"
                ),
                "writer.register('__dpl_source', <arrow table>)",
                f"writer.execute({CREATE_SQL!r}, [])",
                "writer.unregister('__dpl_source')",
            ],
            "outcome": (
                "raised AnalyticalError: execute failed under the hybrid policy: network or I/O "
                "failure (IOException)."
            ),
            "ledger": [],
        },
        "schema differs": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                "import_module('pyarrow')",
                "pa.string()",
                "pa.array(['north', 'south', 'north'], type=pa.string())",
                "pa.int16()",
                "pa.array([2024, 2024, 2024], type=pa.int16())",
                "pa.int32()",
                "pa.array([1, 1, 2], type=pa.int32())",
                "pa.int64()",
                "pa.array([120, 80, None], type=pa.int64())",
                "pa.float64()",
                "pa.array([0.25, 0.75, None], type=pa.float64())",
                "pa.bool_()",
                "pa.array([True, False, None], type=pa.bool_())",
                "pa.date32()",
                (
                    "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                    "type=pa.date32())"
                ),
                "pa.timestamp('us')",
                (
                    "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, "
                    "1, 6, 30, 15), None], type=pa.timestamp('us'))"
                ),
                (
                    "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of "
                    "3>, <array of 3>, <array of 3>, <array of 3>, <array of 3>], "
                    "names=['region', 'year', 'quarter', 'units', 'share', 'final', 'day', "
                    "'loaded_at'])"
                ),
                "writer.register('__dpl_source', <arrow table>)",
                f"writer.execute({CREATE_SQL!r}, [])",
                "writer.unregister('__dpl_source')",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
            ],
            "outcome": (
                "raised PublicationError: Columns of example_units__0123456789ab differ from the "
                "contract."
            ),
            "ledger": [],
        },
        "row count differs": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                "import_module('pyarrow')",
                "pa.string()",
                "pa.array(['north', 'south', 'north'], type=pa.string())",
                "pa.int16()",
                "pa.array([2024, 2024, 2024], type=pa.int16())",
                "pa.int32()",
                "pa.array([1, 1, 2], type=pa.int32())",
                "pa.int64()",
                "pa.array([120, 80, None], type=pa.int64())",
                "pa.float64()",
                "pa.array([0.25, 0.75, None], type=pa.float64())",
                "pa.bool_()",
                "pa.array([True, False, None], type=pa.bool_())",
                "pa.date32()",
                (
                    "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                    "type=pa.date32())"
                ),
                "pa.timestamp('us')",
                (
                    "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, "
                    "1, 6, 30, 15), None], type=pa.timestamp('us'))"
                ),
                (
                    "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of "
                    "3>, <array of 3>, <array of 3>, <array of 3>, <array of 3>], "
                    "names=['region', 'year', 'quarter', 'units', 'share', 'final', 'day', "
                    "'loaded_at'])"
                ),
                "writer.register('__dpl_source', <arrow table>)",
                f"writer.execute({CREATE_SQL!r}, [])",
                "writer.unregister('__dpl_source')",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
            ],
            "outcome": (
                "raised PublicationError: example_units__0123456789ab holds 4 rows, not the "
                "source's."
            ),
            "ledger": [],
        },
        "duplicate keys": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                "import_module('pyarrow')",
                "pa.string()",
                "pa.array(['north', 'south', 'north'], type=pa.string())",
                "pa.int16()",
                "pa.array([2024, 2024, 2024], type=pa.int16())",
                "pa.int32()",
                "pa.array([1, 1, 2], type=pa.int32())",
                "pa.int64()",
                "pa.array([120, 80, None], type=pa.int64())",
                "pa.float64()",
                "pa.array([0.25, 0.75, None], type=pa.float64())",
                "pa.bool_()",
                "pa.array([True, False, None], type=pa.bool_())",
                "pa.date32()",
                (
                    "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                    "type=pa.date32())"
                ),
                "pa.timestamp('us')",
                (
                    "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, "
                    "1, 6, 30, 15), None], type=pa.timestamp('us'))"
                ),
                (
                    "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of "
                    "3>, <array of 3>, <array of 3>, <array of 3>, <array of 3>], "
                    "names=['region', 'year', 'quarter', 'units', 'share', 'final', 'day', "
                    "'loaded_at'])"
                ),
                "writer.register('__dpl_source', <arrow table>)",
                f"writer.execute({CREATE_SQL!r}, [])",
                "writer.unregister('__dpl_source')",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
            ],
            "outcome": "raised PublicationError: example_units__0123456789ab has duplicate keys.",
            "ledger": [],
        },
        "profile differs": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                "import_module('pyarrow')",
                "pa.string()",
                "pa.array(['north', 'south', 'north'], type=pa.string())",
                "pa.int16()",
                "pa.array([2024, 2024, 2024], type=pa.int16())",
                "pa.int32()",
                "pa.array([1, 1, 2], type=pa.int32())",
                "pa.int64()",
                "pa.array([120, 80, None], type=pa.int64())",
                "pa.float64()",
                "pa.array([0.25, 0.75, None], type=pa.float64())",
                "pa.bool_()",
                "pa.array([True, False, None], type=pa.bool_())",
                "pa.date32()",
                (
                    "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                    "type=pa.date32())"
                ),
                "pa.timestamp('us')",
                (
                    "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, "
                    "1, 6, 30, 15), None], type=pa.timestamp('us'))"
                ),
                (
                    "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of "
                    "3>, <array of 3>, <array of 3>, <array of 3>, <array of 3>], "
                    "names=['region', 'year', 'quarter', 'units', 'share', 'final', 'day', "
                    "'loaded_at'])"
                ),
                "writer.register('__dpl_source', <arrow table>)",
                f"writer.execute({CREATE_SQL!r}, [])",
                "writer.unregister('__dpl_source')",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
                f"reader.execute({PROFILE_SQL!r}, [])",
            ],
            "outcome": (
                "raised PublicationError: The profile of column region differs from the source."
            ),
            "ledger": [],
        },
        "content differs": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                "import_module('pyarrow')",
                "pa.string()",
                "pa.array(['north', 'south', 'north'], type=pa.string())",
                "pa.int16()",
                "pa.array([2024, 2024, 2024], type=pa.int16())",
                "pa.int32()",
                "pa.array([1, 1, 2], type=pa.int32())",
                "pa.int64()",
                "pa.array([120, 80, None], type=pa.int64())",
                "pa.float64()",
                "pa.array([0.25, 0.75, None], type=pa.float64())",
                "pa.bool_()",
                "pa.array([True, False, None], type=pa.bool_())",
                "pa.date32()",
                (
                    "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                    "type=pa.date32())"
                ),
                "pa.timestamp('us')",
                (
                    "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, "
                    "1, 6, 30, 15), None], type=pa.timestamp('us'))"
                ),
                (
                    "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of "
                    "3>, <array of 3>, <array of 3>, <array of 3>, <array of 3>], "
                    "names=['region', 'year', 'quarter', 'units', 'share', 'final', 'day', "
                    "'loaded_at'])"
                ),
                "writer.register('__dpl_source', <arrow table>)",
                f"writer.execute({CREATE_SQL!r}, [])",
                "writer.unregister('__dpl_source')",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
                f"reader.execute({PROFILE_SQL!r}, [])",
                f"reader.execute({ROWS_SQL!r}, [])",
            ],
            "outcome": (
                "raised PublicationError: Content of example_units__0123456789ab differs from the "
                "source."
            ),
            "ledger": [],
        },
        "acceptance not visible": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"writer.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                "import_module('pyarrow')",
                "pa.string()",
                "pa.array(['north', 'south', 'north'], type=pa.string())",
                "pa.int16()",
                "pa.array([2024, 2024, 2024], type=pa.int16())",
                "pa.int32()",
                "pa.array([1, 1, 2], type=pa.int32())",
                "pa.int64()",
                "pa.array([120, 80, None], type=pa.int64())",
                "pa.float64()",
                "pa.array([0.25, 0.75, None], type=pa.float64())",
                "pa.bool_()",
                "pa.array([True, False, None], type=pa.bool_())",
                "pa.date32()",
                (
                    "pa.array([datetime.date(2024, 3, 31), datetime.date(2024, 3, 31), None], "
                    "type=pa.date32())"
                ),
                "pa.timestamp('us')",
                (
                    "pa.array([datetime.datetime(2024, 4, 1, 6, 30), datetime.datetime(2024, 4, "
                    "1, 6, 30, 15), None], type=pa.timestamp('us'))"
                ),
                (
                    "pa.Table.from_arrays([<array of 3>, <array of 3>, <array of 3>, <array of "
                    "3>, <array of 3>, <array of 3>, <array of 3>, <array of 3>], "
                    "names=['region', 'year', 'quarter', 'units', 'share', 'final', 'day', "
                    "'loaded_at'])"
                ),
                "writer.register('__dpl_source', <arrow table>)",
                f"writer.execute({CREATE_SQL!r}, [])",
                "writer.unregister('__dpl_source')",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
                f"reader.execute({PROFILE_SQL!r}, [])",
                f"reader.execute({ROWS_SQL!r}, [])",
                (
                    f"writer.execute({INSERT_SQL!r}, ['example.units', {PARQUET!r}, {CATALOG!r}, "
                    f"{CONTENT_SHA256!r}, {TABLE!r}, 3, '2026-12-07T10:00:01'])"
                ),
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
            ],
            "outcome": (
                "raised PublicationError: The verifying session cannot see the recorded acceptance."
            ),
            "ledger": [],
        },
        "reused, then content differs": {
            "calls": [
                "writer.connect()",
                "writer.execute('SELECT current_database()', [])",
                f"writer.execute({LEDGER_DDL!r}, [])",
                "reader.connect()",
                (
                    f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', "
                    "'dpl_publications'])"
                ),
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
                f"reader.execute({COLUMNS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
                f"reader.execute({COUNT_SQL!r}, [])",
                f"reader.execute({DISTINCT_SQL!r}, [])",
                f"reader.execute({PROFILE_SQL!r}, [])",
                f"reader.execute({ROWS_SQL!r}, [])",
            ],
            "outcome": (
                "raised PublicationError: Content of example_units__0123456789ab differs from the "
                "source."
            ),
            "ledger": [
                [
                    "example.units",
                    PARQUET,
                    CATALOG,
                    CONTENT_SHA256,
                    TABLE,
                    3,
                    "2026-12-01 09:00:00",
                ],
            ],
        },
    },
    "ledger lookups": {
        "no ledger": [
            "reader.connect()",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
            "returned False",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            "returned []",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['odd\"db', 'sch ema', 'dpl_publications'])",
            "returned []",
        ],
        "empty ledger": [
            "reader.connect()",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
            "returned False",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            (
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', "
                "'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'])"
            ),
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            f"reader.execute({LATEST_SQL!r}, ['example.units'])",
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            f"reader.execute({LATEST_SQL!r}, ['other'])",
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            f"reader.execute({LEDGER_ROWS_SQL!r}, [])",
            "returned []",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['odd\"db', 'sch ema', 'dpl_publications'])",
            (
                "reader.execute('SELECT dataset_id, parquet_sha256, content_sha256, table_name, "
                'row_count, CAST(accepted_at AS VARCHAR) AS accepted_at FROM "odd""db"."sch '
                'ema"."dpl_publications" ORDER BY accepted_at DESC\', [])'
            ),
            "returned []",
        ],
        "two pins": [
            "reader.connect()",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', {TABLE!r}])",
            "returned False",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            f"reader.execute({ACCEPTED_SQL!r}, ['example.units', {PARQUET!r}])",
            (
                f'returned "LedgerEntry(content_sha256={CONTENT_SHA256!r}, table={TABLE!r}, '
                "rows=3, accepted_at='2026-12-01 09:00:00')\""
            ),
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            (
                f"reader.execute({ACCEPTED_SQL!r}, ['example.units', "
                "'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'])"
            ),
            (
                f'returned "LedgerEntry(content_sha256={CONTENT_SHA256!r}, '
                "table='example_units__eeeeeeeeeeee', rows=3, accepted_at='2026-12-02 09:00:00')\""
            ),
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            f"reader.execute({LATEST_SQL!r}, ['example.units'])",
            (
                "returned ['example_units__eeeeeeeeeeee', "
                "'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee']"
            ),
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            f"reader.execute({LATEST_SQL!r}, ['other'])",
            "returned None",
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['example_db', 'main', 'dpl_publications'])",
            f"reader.execute({LEDGER_ROWS_SQL!r}, [])",
            (
                "returned [{'dataset_id': 'example.units', 'parquet_sha256': "
                "'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee', "
                f"'content_sha256': {CONTENT_SHA256!r}, 'table_name': "
                "'example_units__eeeeeeeeeeee', 'row_count': 3, 'accepted_at': '2026-12-02 "
                f"09:00:00'}}, {{'dataset_id': 'example.units', 'parquet_sha256': {PARQUET!r}, "
                f"'content_sha256': {CONTENT_SHA256!r}, 'table_name': {TABLE!r}, 'row_count': 3, "
                "'accepted_at': '2026-12-01 09:00:00'}]"
            ),
            f"reader.execute({TABLE_EXISTS_SQL!r}, ['odd\"db', 'sch ema', 'dpl_publications'])",
            (
                "reader.execute('SELECT dataset_id, parquet_sha256, content_sha256, table_name, "
                'row_count, CAST(accepted_at AS VARCHAR) AS accepted_at FROM "odd""db"."sch '
                'ema"."dpl_publications" ORDER BY accepted_at DESC\', [])'
            ),
            (
                "returned [{'dataset_id': 'example.units', 'parquet_sha256': "
                "'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee', "
                f"'content_sha256': {CONTENT_SHA256!r}, 'table_name': "
                "'example_units__eeeeeeeeeeee', 'row_count': 3, 'accepted_at': '2026-12-02 "
                f"09:00:00'}}, {{'dataset_id': 'example.units', 'parquet_sha256': {PARQUET!r}, "
                f"'content_sha256': {CONTENT_SHA256!r}, 'table_name': {TABLE!r}, 'row_count': 3, "
                "'accepted_at': '2026-12-01 09:00:00'}]"
            ),
        ],
    },
    "accounts": {
        "LITE_PLANS": [
            "free",
            "lite",
        ],
        "'free' None": {
            "match": "not-configured",
            "describe": {
                "organization_match": "not-configured",
                "plan": "free",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": None,
        },
        "'free' \"example_user's Organization\"": {
            "match": "organization-name",
            "describe": {
                "organization_match": "organization-name",
                "plan": "free",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": None,
        },
        "'free' 'example_user'": {
            "match": "user-name",
            "describe": {
                "organization_match": "user-name",
                "plan": "free",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": None,
        },
        "'free' 'Example_User'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "free",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'free' 'another_org'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "free",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'lite' None": {
            "match": "not-configured",
            "describe": {
                "organization_match": "not-configured",
                "plan": "lite",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": None,
        },
        "'lite' \"example_user's Organization\"": {
            "match": "organization-name",
            "describe": {
                "organization_match": "organization-name",
                "plan": "lite",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": None,
        },
        "'lite' 'example_user'": {
            "match": "user-name",
            "describe": {
                "organization_match": "user-name",
                "plan": "lite",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": None,
        },
        "'lite' 'Example_User'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "lite",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'lite' 'another_org'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "lite",
                "plan_is_lite": True,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'Lite' None": {
            "match": "not-configured",
            "describe": {
                "organization_match": "not-configured",
                "plan": "Lite",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'Lite', not Lite; hosted writes "
                "are refused."
            ),
        },
        "'Lite' \"example_user's Organization\"": {
            "match": "organization-name",
            "describe": {
                "organization_match": "organization-name",
                "plan": "Lite",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'Lite', not Lite; hosted writes "
                "are refused."
            ),
        },
        "'Lite' 'example_user'": {
            "match": "user-name",
            "describe": {
                "organization_match": "user-name",
                "plan": "Lite",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'Lite', not Lite; hosted writes "
                "are refused."
            ),
        },
        "'Lite' 'Example_User'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "Lite",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'Lite' 'another_org'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "Lite",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'free_trial' None": {
            "match": "not-configured",
            "describe": {
                "organization_match": "not-configured",
                "plan": "free_trial",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'free_trial', not Lite; hosted "
                "writes are refused."
            ),
        },
        "'free_trial' \"example_user's Organization\"": {
            "match": "organization-name",
            "describe": {
                "organization_match": "organization-name",
                "plan": "free_trial",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'free_trial', not Lite; hosted "
                "writes are refused."
            ),
        },
        "'free_trial' 'example_user'": {
            "match": "user-name",
            "describe": {
                "organization_match": "user-name",
                "plan": "free_trial",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'free_trial', not Lite; hosted "
                "writes are refused."
            ),
        },
        "'free_trial' 'Example_User'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "free_trial",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'free_trial' 'another_org'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "free_trial",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'business' None": {
            "match": "not-configured",
            "describe": {
                "organization_match": "not-configured",
                "plan": "business",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'business', not Lite; hosted "
                "writes are refused."
            ),
        },
        "'business' \"example_user's Organization\"": {
            "match": "organization-name",
            "describe": {
                "organization_match": "organization-name",
                "plan": "business",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'business', not Lite; hosted "
                "writes are refused."
            ),
        },
        "'business' 'example_user'": {
            "match": "user-name",
            "describe": {
                "organization_match": "user-name",
                "plan": "business",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan 'business', not Lite; hosted "
                "writes are refused."
            ),
        },
        "'business' 'Example_User'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "business",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'business' 'another_org'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "business",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'' None": {
            "match": "not-configured",
            "describe": {
                "organization_match": "not-configured",
                "plan": "",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan '', not Lite; hosted writes are "
                "refused."
            ),
        },
        "'' \"example_user's Organization\"": {
            "match": "organization-name",
            "describe": {
                "organization_match": "organization-name",
                "plan": "",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan '', not Lite; hosted writes are "
                "refused."
            ),
        },
        "'' 'example_user'": {
            "match": "user-name",
            "describe": {
                "organization_match": "user-name",
                "plan": "",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": None,
            "writes": (
                "raised Rejected: The organisation reports plan '', not Lite; hosted writes are "
                "refused."
            ),
        },
        "'' 'Example_User'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "'' 'another_org'": {
            "match": "mismatch",
            "describe": {
                "organization_match": "mismatch",
                "plan": "",
                "plan_is_lite": False,
                "region": "example-region-1",
            },
            "reads": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
            "writes": (
                "raised Rejected: The token belongs to an account that MOTHERDUCK_ORGANIZATION "
                "does not name."
            ),
        },
        "read_account strings local": [
            "raised ValueError: md_user_info() needs a hybrid session.",
        ],
        "read_account strings remote": [
            "raised ValueError: md_user_info() needs a hybrid session.",
        ],
        "read_account strings hybrid": [
            "connection.connect()",
            f"connection.execute({MD_USER_INFO_SQL!r}, [])",
            (
                "returned 'Account(organization_name=\"example_user\\'s Organization\", "
                "user_name=\\'example_user\\', plan=\\'free\\', region=\\'example-region-1\\')'"
            ),
        ],
        "read_account non-strings local": [
            "raised ValueError: md_user_info() needs a hybrid session.",
        ],
        "read_account non-strings remote": [
            "raised ValueError: md_user_info() needs a hybrid session.",
        ],
        "read_account non-strings hybrid": [
            "connection.connect()",
            f"connection.execute({MD_USER_INFO_SQL!r}, [])",
            (
                "returned 'Account(organization_name=\\'example_org\\', user_name=\\'None\\', "
                "plan=\\'1\\', region=\"b\\'region\\'\")'"
            ),
        ],
    },
}


SCENARIOS = scenarios(analytical_engine, motherduck_account, motherduck_publication)
REQUIRES = {"read-only": "duckdb", "arrow tables": "pyarrow"}
"""Scenario groups that need a real driver: DuckDB's parser, and pyarrow's types."""
CASES = [(group, case) for group, cases in FROZEN.items() for case in cases]


@cache
def _run(group: str) -> Any:
    return _plain(SCENARIOS[group]())


def _observed(group: str) -> Any:
    driver = REQUIRES.get(group)
    if driver is not None:
        pytest.importorskip(driver)
    return _run(group)


@pytest.mark.parametrize(("group", "case"), CASES)
def test_calls_and_outcomes_are_frozen(group: str, case: str) -> None:
    assert _observed(group)[case] == FROZEN[group][case]


@pytest.mark.parametrize("group", list(FROZEN))
def test_every_case_is_frozen_in_order(group: str) -> None:
    assert list(_observed(group)) == list(FROZEN[group])


def test_every_scenario_group_is_frozen() -> None:
    assert list(SCENARIOS) == list(FROZEN)


def test_table_names_ledger_ddl_and_statements_are_frozen() -> None:
    publication = motherduck_publication
    plan = publication.TablePlan.build(_source(publication), DATABASE, SCHEMA)
    assert plan.table == TABLE == f"example_units__{PARQUET[:12]}"
    assert plan.content_sha256 == CONTENT_SHA256
    assert (publication.LEDGER, publication.SOURCE_VIEW) == ("dpl_publications", "__dpl_source")
    assert publication.ledger_ddl(DATABASE, SCHEMA) == LEDGER_DDL
    assert plan.create_sql() == CREATE_SQL
    assert plan.qualified() == f'"{DATABASE}"."{SCHEMA}"."{TABLE}"'
    assert f"SELECT count(*) FROM {plan.qualified()}" == COUNT_SQL
    assert f"SELECT * FROM {plan.qualified()}" == ROWS_SQL


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
