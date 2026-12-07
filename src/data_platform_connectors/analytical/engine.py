"""One analytical query interface over local DuckDB and MotherDuck, with explicit policies.

* ``local`` (the default) - an in-process DuckDB database. It never reaches MotherDuck:
  extension auto-loading is off, the configuration is locked, and any statement (or string
  parameter) that names ``md:`` or the MotherDuck extension is refused before execution. That
  last guard matters because a token-less MotherDuck attach starts an interactive browser
  login, even in a local database, once another session has loaded the extension.
* ``remote`` - a MotherDuck connection in SaaS mode: the client refuses local file and
  extension access, so only MotherDuck data can be read.
* ``hybrid`` - a MotherDuck connection without SaaS mode, so local data (registered Arrow
  tables, local files) can be joined with MotherDuck tables (dual execution).

There is no fallback in either direction: a failure under one policy is raised as
:class:`AnalyticalError` naming that policy and is never retried under another. Errors carry
a fixed category and the DuckDB exception class only, never the message, which may quote
paths, database names or server text.

Where a query actually ran is not assumed from the policy. :meth:`AnalyticalEngine.explain`
reads MotherDuck's plan, which marks each operator ``(L)`` (client) or ``(R)`` (MotherDuck);
without those markers the location is reported as unknown.

A session opened with ``read_only=True`` accepts exactly one ``SELECT`` per call. The
statement type comes from DuckDB's own parser, not from pattern matching.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from enum import StrEnum
from importlib import import_module
from typing import Any

from data_platform_connectors.analytical.motherduck.settings import MotherDuckSettings


class Policy(StrEnum):
    LOCAL = "local"
    REMOTE = "remote"
    HYBRID = "hybrid"


DEFAULT_POLICY = Policy.LOCAL
# ``md:``/``motherduck:`` targets, the extension's name, and ``md``, its alias.
_MOTHERDUCK_REFERENCE = re.compile(r"md:|motherduck|\b(?:install|load)\s+['\"]?md\b", re.IGNORECASE)
# MotherDuck plan boxes read like "╭─ Hash Group By (R) ───╮".
_PLAN_OPERATOR = re.compile(r"─ ([A-Za-z][A-Za-z0-9_ ]*?) \((L|R)\)")
_MAX_BATCH = 1_000_000
_CATEGORIES: dict[str, str] = {
    "CatalogException": "a catalog object is missing or already exists",
    "BinderException": "binding failed (unknown name or type mismatch)",
    "ParserException": "the SQL could not be parsed",
    "ConstraintException": "a constraint was violated",
    "PermissionException": "the operation is not permitted under this policy",
    "IOException": "network or I/O failure",
    "HTTPException": "network or I/O failure",
    "InvalidInputException": "invalid input (authentication, settings or arguments)",
    "ConversionException": "a value could not be converted",
    "TransactionException": "a transaction conflict occurred",
    "OutOfMemoryException": "out of memory",
    "InterruptException": "the query was interrupted",
}

# Fixed phrases that identify a failure better than its class; the message is never kept.
_PHRASES: tuple[tuple[str, str], ...] = (
    ("not available on your plan", "not available on this MotherDuck plan"),
)

Connector = Callable[[], Any]


class AnalyticalError(RuntimeError):
    """A sanitised failure under one execution policy."""

    def __init__(self, policy: Policy, operation: str, category: str, kind: str | None = None):
        detail = f" ({kind})" if kind else ""
        super().__init__(f"{operation} failed under the {policy.value} policy: {category}{detail}.")
        self.policy = policy
        self.operation = operation
        self.category = category
        self.kind = kind


def sanitise(policy: Policy, operation: str, error: BaseException) -> AnalyticalError:
    """Map any driver error to a fixed category; the message is never kept."""
    if isinstance(error, AnalyticalError):
        return error
    kind = type(error).__name__
    text = str(error).lower()
    for phrase, category in _PHRASES:
        if phrase in text:
            return AnalyticalError(policy, operation, category, kind)
    return AnalyticalError(policy, operation, _CATEGORIES.get(kind, "unexpected error"), kind)


def _duckdb() -> Any:
    try:
        return import_module("duckdb")
    except ImportError:
        raise AnalyticalError(
            DEFAULT_POLICY,
            "connect",
            "DuckDB is not installed (poetry install --extras motherduck, or analytics)",
        ) from None


def local_connector(path: str = ":memory:", *, read_only: bool = False) -> Connector:
    """An in-process DuckDB database that cannot load extensions or change its settings."""

    def connect() -> Any:
        options: dict[str, Any] = {}
        if read_only and path != ":memory:":
            options["read_only"] = True  # DuckDB refuses read-only in-memory databases.
        connection = _duckdb().connect(
            path,
            config={
                "autoload_known_extensions": False,
                "autoinstall_known_extensions": False,
                "allow_community_extensions": False,
            },
            **options,
        )
        connection.execute("SET lock_configuration = true")
        return connection

    return connect


def motherduck_connector(
    settings: MotherDuckSettings, policy: Policy, *, with_database: bool = True
) -> Connector:
    """A MotherDuck connection; the token travels only in the ``config`` mapping."""
    if policy is Policy.LOCAL:
        raise ValueError("The local policy never connects to MotherDuck.")

    def connect() -> Any:
        return _duckdb().connect(
            settings.uri(saas_mode=policy is Policy.REMOTE, with_database=with_database),
            config=settings.connection_config(),
        )

    return connect


@dataclass(frozen=True, slots=True)
class QueryResult:
    policy: Policy
    columns: tuple[str, ...]
    rows: tuple[tuple[Any, ...], ...]
    elapsed_ms: float


@dataclass(frozen=True, slots=True)
class ExecutionPlan:
    """Where a query's operators run, and how that is known."""

    policy: Policy
    local_operators: tuple[str, ...]
    remote_operators: tuple[str, ...]
    basis: str  # "policy" (local by construction), "plan-markers" or "unknown"

    @property
    def runs(self) -> str:
        if self.basis == "policy":
            return "local"
        if self.basis == "unknown":
            return "unknown"
        if self.local_operators and self.remote_operators:
            return "local and remote"
        return "remote" if self.remote_operators else "local"

    def describe(self) -> dict[str, object]:
        return {
            "runs": self.runs,
            "basis": self.basis,
            "local_operators": list(self.local_operators),
            "remote_operators": list(self.remote_operators),
        }


def parse_plan(policy: Policy, text: str) -> ExecutionPlan:
    """Read MotherDuck's ``(L)``/``(R)`` operator markers from ``EXPLAIN`` output."""
    found = _PLAN_OPERATOR.findall(text)
    if not found:
        return ExecutionPlan(policy, (), (), "unknown")
    local = tuple(name.strip() for name, where in found if where == "L")
    remote = tuple(name.strip() for name, where in found if where == "R")
    return ExecutionPlan(policy, local, remote, "plan-markers")


class AnalyticalEngine:
    """Runs SQL under exactly one policy; never falls back to another."""

    def __init__(self, policy: Policy, connector: Connector, *, read_only: bool = False) -> None:
        self.policy = policy
        self.read_only = read_only
        self._connector = connector
        self._connection: Any = None

    @classmethod
    def local(cls, path: str = ":memory:", *, read_only: bool = False) -> AnalyticalEngine:
        return cls(Policy.LOCAL, local_connector(path, read_only=read_only), read_only=read_only)

    @classmethod
    def motherduck(
        cls,
        settings: MotherDuckSettings,
        policy: Policy,
        *,
        with_database: bool = True,
        read_only: bool = False,
    ) -> AnalyticalEngine:
        return cls(
            policy,
            motherduck_connector(settings, policy, with_database=with_database),
            read_only=read_only,
        )

    @contextmanager
    def _guard(self, operation: str) -> Iterator[None]:
        try:
            yield
        except AnalyticalError:
            raise
        except Exception as error:
            raise sanitise(self.policy, operation, error) from None

    @property
    def connection(self) -> Any:
        if self._connection is None:
            with self._guard("connect"):
                self._connection = self._connector()
        return self._connection

    def _check(self, sql: str, parameters: Sequence[object]) -> None:
        if self.policy is not Policy.LOCAL:
            return
        texts = [sql, *(value for value in parameters if isinstance(value, str))]
        if any(_MOTHERDUCK_REFERENCE.search(text) for text in texts):
            raise AnalyticalError(
                self.policy, "query", "the local policy refuses MotherDuck references"
            )

    def statement_types(self, sql: str) -> tuple[str, ...]:
        """The statement types DuckDB's parser finds in ``sql`` (nothing is executed)."""
        with self._guard("parse"):
            statements = self.connection.extract_statements(sql)
            return tuple(getattr(item.type, "name", str(item.type)) for item in statements)

    def _require_select(self, sql: str, operation: str) -> None:
        if self.statement_types(sql) != ("SELECT",):
            raise AnalyticalError(self.policy, operation, "only one SELECT statement is accepted")

    def _prepare(self, sql: str, parameters: Sequence[object], operation: str) -> None:
        self._check(sql, parameters)
        if self.read_only:
            self._require_select(sql, operation)

    def _run(self, sql: str, parameters: Sequence[object], operation: str) -> QueryResult:
        started = time.perf_counter()
        with self._guard(operation):
            cursor = self.connection.execute(sql, list(parameters))
            rows = tuple(tuple(row) for row in cursor.fetchall())
            columns = tuple(item[0] for item in (cursor.description or ()))
        return QueryResult(self.policy, columns, rows, (time.perf_counter() - started) * 1000)

    def query(self, sql: str, parameters: Sequence[object] = ()) -> QueryResult:
        """Run one parameterised statement and fetch every row."""
        self._prepare(sql, parameters, "query")
        return self._run(sql, parameters, "query")

    def execute(self, sql: str, parameters: Sequence[object] = ()) -> None:
        """Run one parameterised statement without fetching (refused in read-only sessions)."""
        if self.read_only:
            raise AnalyticalError(self.policy, "execute", "the session is read-only")
        self._check(sql, parameters)
        with self._guard("execute"):
            self.connection.execute(sql, list(parameters))

    def scalar(self, sql: str, parameters: Sequence[object] = ()) -> Any:
        rows = self.query(sql, parameters).rows
        return rows[0][0] if rows else None

    def arrow(self, sql: str, parameters: Sequence[object] = ()) -> Any:
        """The full result of one ``SELECT`` as a ``pyarrow.Table``."""
        self._check(sql, parameters)
        self._require_select(sql, "arrow")
        with self._guard("arrow"):
            return self.connection.sql(sql, params=list(parameters) or None).to_arrow_table()

    def stream(
        self, sql: str, parameters: Sequence[object] = (), *, batch_size: int = 10_000
    ) -> Iterator[Any]:
        """Yield the result of one ``SELECT`` as Arrow record batches of bounded size."""
        if not 1 <= batch_size <= _MAX_BATCH:
            raise ValueError(f"batch_size must be between 1 and {_MAX_BATCH}.")
        self._check(sql, parameters)
        self._require_select(sql, "stream")
        with self._guard("stream"):
            relation = self.connection.sql(sql, params=list(parameters) or None)
            batches = iter(relation.to_arrow_reader(batch_size))
        while True:
            with self._guard("stream"):
                batch = next(batches, None)  # never StopIteration inside the guard
            if batch is None:
                return
            yield batch

    def explain(self, sql: str, parameters: Sequence[object] = ()) -> ExecutionPlan:
        """Where one ``SELECT`` would run; the local policy is local by construction."""
        self._check(sql, parameters)
        self._require_select(sql, "explain")
        if self.policy is Policy.LOCAL:
            return ExecutionPlan(self.policy, (), (), "policy")
        rows = self._run(f"EXPLAIN {sql}", parameters, "explain").rows
        return parse_plan(self.policy, "\n".join(str(cell) for row in rows for cell in row))

    def health(self) -> dict[str, object]:
        """Open the session if needed and time one trivial query."""
        started = time.perf_counter()
        healthy = self.scalar("SELECT 1") == 1
        return {
            "policy": self.policy.value,
            "healthy": healthy,
            "round_trip_ms": round((time.perf_counter() - started) * 1000, 1),
        }

    def tables(self, database: str, schema: str) -> list[dict[str, object]]:
        """Base tables of one schema: name, estimated rows and column count."""
        result = self.query(
            "SELECT table_name, estimated_size, column_count FROM duckdb_tables() "
            "WHERE database_name = ? AND schema_name = ? ORDER BY table_name",
            (database, schema),
        )
        return [dict(zip(result.columns, row, strict=True)) for row in result.rows]

    def columns(self, database: str, schema: str, table: str) -> tuple[tuple[str, str], ...]:
        """Column names and upper-case types of one table, in ordinal order."""
        rows = self.query(
            "SELECT column_name, upper(data_type) FROM information_schema.columns "
            "WHERE table_catalog = ? AND table_schema = ? AND table_name = ? "
            "ORDER BY ordinal_position",
            (database, schema, table),
        ).rows
        return tuple((str(name), str(kind)) for name, kind in rows)

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """``BEGIN`` ... ``COMMIT``; any exception rolls back and is re-raised."""
        if self.read_only:
            raise AnalyticalError(self.policy, "transaction", "the session is read-only")
        self.execute("BEGIN TRANSACTION")
        try:
            yield
        except BaseException:
            with suppress(AnalyticalError):
                self.execute("ROLLBACK")
            raise
        self.execute("COMMIT")

    def register(self, name: str, table: Any) -> None:
        """Expose a local Arrow table to SQL (local and hybrid policies only)."""
        if self.policy is Policy.REMOTE:
            raise AnalyticalError(self.policy, "register", "remote queries cannot read local data")
        with self._guard("register"):
            self.connection.register(name, table)

    def unregister(self, name: str) -> None:
        with self._guard("unregister"):
            self.connection.unregister(name)

    def close(self) -> None:
        if self._connection is not None:
            with suppress(Exception):
                self._connection.close()
            self._connection = None

    def __enter__(self) -> AnalyticalEngine:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def quote(identifier: str) -> str:
    """A double-quoted SQL identifier."""
    if not identifier or "\x00" in identifier:
        raise ValueError("Invalid identifier.")
    return '"' + identifier.replace('"', '""') + '"'
