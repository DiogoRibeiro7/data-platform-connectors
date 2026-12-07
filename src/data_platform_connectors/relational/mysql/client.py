"""A small, typed client for MySQL-protocol databases (TiDB, MySQL) over PyMySQL.

What it guarantees:

* **No server text in errors.** Driver failures become :class:`MySQLError` with an error
  number and a fixed category. Server messages can quote user names, hosts or statement
  fragments, so they are dropped, and the original exception is not chained.
* **TLS and timeouts.** Connections use the caller's TLS context, connect/read/write
  timeouts, and a per-session ``max_execution_time`` and lock-wait timeout.
* **Explicit transactions.** Autocommit is off; :meth:`MySQLClient.transaction` commits
  on success and rolls back on any failure.
* **Parameters only.** Values always travel as driver parameters; identifiers go through
  :func:`quote_identifier`.
* **Read-only clients refuse writes.** The statement allow-list is a second line of
  defence: TiDB does not enforce ``START TRANSACTION READ ONLY``, so read-only access must
  come from the identity's privileges (the reader role has ``SELECT`` only).
* **Small pool.** Idle connections are reused after a liveness ping; broken ones are closed.
"""

from __future__ import annotations

import re
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from importlib import import_module
from typing import Any, Protocol

from data_platform_connectors.relational.tidb.settings import TidbSettings

Row = tuple[object, ...]
Params = Sequence[object] | None

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
_LEADING_COMMENTS = re.compile(r"\A(?:\s+|/\*.*?\*/|--[^\n]*\n|#[^\n]*\n)*", re.DOTALL)
_READ_KEYWORDS = frozenset({"SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "WITH"})
_WRITE_WORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|REPLACE|MERGE|CREATE|ALTER|DROP|TRUNCATE|RENAME|GRANT|REVOKE"
    r"|LOAD|CALL|HANDLER|LOCK|SET)\b|\bINTO\s+(?:OUTFILE|DUMPFILE)\b|\bFOR\s+(?:UPDATE|SHARE)\b"
    r"|\bLOCK\s+IN\s+SHARE\s+MODE\b",
    re.IGNORECASE,
)

# Error numbers mapped to fixed, value-free descriptions.
_CATEGORIES: dict[int, str] = {
    1040: "too many connections",
    1044: "access denied to the database",
    1045: "access denied (check the user name and password)",
    1049: "unknown database",
    1050: "table already exists",
    1054: "unknown column",
    1062: "duplicate key",
    1064: "SQL syntax error",
    1105: "the server reported an internal error",
    1142: "permission denied for this statement",
    1143: "permission denied for a column",
    1146: "table does not exist",
    1205: "lock wait timeout",
    1213: "deadlock; the transaction was rolled back",
    1227: "a privilege the identity lacks is required",
    1290: "the server refuses this statement in its current mode",
    1366: "a value does not fit its column",
    1406: "a value is too long for its column",
    1451: "a foreign key prevents the change",
    2003: "cannot connect to the server",
    2005: "unknown server host",
    2006: "the server connection was lost",
    2013: "the server connection was lost during a query",
    3024: "the statement exceeded max_execution_time",
    8004: "the transaction is too large",
    8022: "the transaction commit failed and was rolled back",
    8028: "the table schema changed during the transaction",
    9007: "a write conflict; retry the transaction",
}


class MySQLError(RuntimeError):
    """A sanitised database failure: an operation, a category and an error number."""

    def __init__(self, operation: str, category: str, code: int | None = None) -> None:
        detail = f" (MySQL error {code})" if code is not None else ""
        super().__init__(f"{operation} failed: {category}{detail}.")
        self.operation = operation
        self.category = category
        self.code = code


class ReadOnlyViolation(MySQLError):
    """A read-only client was asked to run a statement that is not a pure read."""

    def __init__(self) -> None:
        super().__init__("read-only statement check", "the statement could write")


class Cursor(Protocol):
    """The PyMySQL cursor surface this client uses."""

    rowcount: int

    def execute(self, query: str, args: object = ...) -> int: ...

    def executemany(self, query: str, args: Sequence[Sequence[object]]) -> int | None: ...

    def fetchall(self) -> Sequence[Row]: ...

    def close(self) -> None: ...


class Connection(Protocol):
    """The PyMySQL connection surface this client uses."""

    def cursor(self) -> Cursor: ...

    def begin(self) -> None: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...

    def ping(self, reconnect: bool = ...) -> object: ...

    def close(self) -> None: ...


Connector = Callable[[], Connection]


def quote_identifier(name: str) -> str:
    """Back-quote a validated identifier; anything unusual is refused, never escaped."""
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError("Invalid SQL identifier.")
    return f"`{name}`"


def sanitise(operation: str, error: BaseException) -> MySQLError:
    """Turn any driver or socket failure into a value-free :class:`MySQLError`."""
    if isinstance(error, MySQLError):
        return error
    code = error.args[0] if error.args and isinstance(error.args[0], int) else None
    if code is not None:
        category = _CATEGORIES.get(code, "the server rejected the request")
        return MySQLError(operation, category, code)
    name = type(error).__name__
    if "SSL" in name or "Certificate" in name:
        return MySQLError(operation, "TLS negotiation or certificate verification failed")
    if isinstance(error, TimeoutError):
        return MySQLError(operation, "timed out")
    if isinstance(error, OSError):
        return MySQLError(operation, "a network error occurred")
    return MySQLError(operation, f"unexpected {name}")


def as_int(value: object, *, default: int | None = None) -> int:
    """Convert a driver value (int, Decimal or digit string) to ``int``; refuse anything else."""
    if value is None and default is not None:
        return default
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, Decimal) and value == value.to_integral_value():
        return int(value)
    if isinstance(value, str) and value.lstrip("-").isdigit():
        return int(value)
    raise MySQLError("result", "the server returned a non-integer where one was expected")


def is_read_only_statement(sql: str) -> bool:
    """Conservative check that ``sql`` is one statement that only reads.

    False positives (a read refused because it mentions a write keyword, for example in a
    string literal) are acceptable; false negatives are not.
    """
    body = _LEADING_COMMENTS.sub("", sql).strip()
    if body.endswith(";"):
        body = body[:-1].rstrip()
    if not body or ";" in body:
        return False
    first = body.split(None, 1)[0].upper()
    if first not in _READ_KEYWORDS:
        return False
    if first == "SHOW":
        return True
    if first in {"EXPLAIN", "DESCRIBE", "DESC"}:
        parts = body.split(None, 1)
        rest = parts[1] if len(parts) == 2 else ""
        words = rest.split(None, 1)
        if words and words[0].upper() == "ANALYZE":
            # EXPLAIN ANALYZE executes its statement, which must itself be a read.
            return len(words) == 2 and is_read_only_statement(words[1])
        return _WRITE_WORDS.search(rest) is None
    return _WRITE_WORDS.search(body) is None


@dataclass(frozen=True, slots=True)
class Timeouts:
    """Client-side socket timeouts (seconds) and server-side limits (milliseconds/seconds)."""

    connect_seconds: int = 10
    read_seconds: int = 120
    write_seconds: int = 120
    statement_ms: int = 60_000
    lock_wait_seconds: int = 20

    def __post_init__(self) -> None:
        for value in (
            self.connect_seconds,
            self.read_seconds,
            self.write_seconds,
            self.statement_ms,
            self.lock_wait_seconds,
        ):
            if type(value) is not int or not 1 <= value <= 86_400_000:
                raise ValueError("Timeouts must be positive integers.")

    def init_command(self) -> str:
        # Integers validated above: safe to format into the session statement.
        return (
            f"SET SESSION max_execution_time = {self.statement_ms}, "
            f"innodb_lock_wait_timeout = {self.lock_wait_seconds}"
        )


def pymysql_connector(
    settings: TidbSettings, timeouts: Timeouts | None = None, *, use_database: bool = True
) -> Connector:
    """A connector for :class:`MySQLClient`; PyMySQL is imported on first use only.

    ``use_database=False`` connects without selecting a database (administrator setup).
    """
    limits = timeouts or Timeouts()

    def connect() -> Connection:
        try:
            driver: Any = import_module("pymysql")
        except ImportError:
            raise MySQLError(
                "connect", "PyMySQL is not installed (poetry install --extras tidb)"
            ) from None
        try:
            connection: Connection = driver.connect(
                host=settings.host,
                port=settings.port,
                user=settings.user,
                password=settings.password.reveal(),
                database=settings.database if use_database else None,
                ssl=settings.ssl_context(),
                connect_timeout=limits.connect_seconds,
                read_timeout=limits.read_seconds,
                write_timeout=limits.write_seconds,
                autocommit=False,
                charset="utf8mb4",
                init_command=limits.init_command(),
                program_name="data-platform-lab",
            )
        except Exception as error:
            raise sanitise("connect", error) from None
        return connection

    return connect


class Transaction:
    """Statements inside one explicit transaction on one pooled connection."""

    def __init__(self, cursor: Cursor, *, read_only: bool) -> None:
        self._cursor = cursor
        self._read_only = read_only

    def _check(self, sql: str) -> None:
        if self._read_only and not is_read_only_statement(sql):
            raise ReadOnlyViolation()

    def execute(self, sql: str, params: Params = None) -> int:
        """Run one statement; returns the affected-row count."""
        self._check(sql)
        try:
            self._cursor.execute(sql, params)
        except Exception as error:
            raise sanitise("statement", error) from None
        return self._cursor.rowcount

    def query(self, sql: str, params: Params = None) -> list[Row]:
        """Run one read and fetch every row."""
        self._check(sql)
        try:
            self._cursor.execute(sql, params)
            return list(self._cursor.fetchall())
        except Exception as error:
            raise sanitise("query", error) from None

    def insert_many(
        self, table: str, columns: Sequence[str], rows: Sequence[Sequence[object]]
    ) -> int:
        """Insert ``rows`` with one multi-row statement (PyMySQL batches ``executemany``)."""
        if self._read_only:
            raise ReadOnlyViolation()
        if not rows:
            return 0
        names = ", ".join(quote_identifier(column) for column in columns)
        placeholders = ", ".join("%s" for _ in columns)
        sql = f"INSERT INTO {quote_identifier(table)} ({names}) VALUES ({placeholders})"
        try:
            self._cursor.executemany(sql, rows)
        except Exception as error:
            raise sanitise("batch insert", error) from None
        if self._cursor.rowcount != len(rows):
            raise MySQLError("batch insert", "the server reported a different row count")
        return len(rows)


class MySQLClient:
    """Pooled access to one database as one identity."""

    def __init__(self, connector: Connector, *, read_only: bool = False, pool_size: int = 2):
        if type(pool_size) is not int or not 1 <= pool_size <= 16:
            raise ValueError("pool_size must be from 1 to 16.")
        self._connector = connector
        self._pool_size = pool_size
        self._idle: list[Connection] = []
        self._lock = threading.Lock()
        self.read_only = read_only

    def without_statement_check(self) -> MySQLClient:
        """A client on the same identity without the client-side read-only check.

        Only for probes that must observe the *server* refusing a write; its privileges
        still apply.
        """
        return MySQLClient(self._connector, read_only=False, pool_size=1)

    def _checkout(self) -> Connection:
        while True:
            with self._lock:
                connection = self._idle.pop() if self._idle else None
            if connection is None:
                return self._connector()
            try:
                connection.ping(reconnect=False)
                return connection
            except Exception:
                _close_quietly(connection)

    def _checkin(self, connection: Connection, *, healthy: bool) -> None:
        with self._lock:
            if healthy and len(self._idle) < self._pool_size:
                self._idle.append(connection)
                return
        _close_quietly(connection)

    @contextmanager
    def transaction(self) -> Iterator[Transaction]:
        """Commit on success; roll back and re-raise (sanitised) on any failure."""
        connection = self._checkout()
        healthy = False
        try:
            try:
                connection.begin()
                cursor = connection.cursor()
            except Exception as error:
                raise sanitise("begin transaction", error) from None
            try:
                yield Transaction(cursor, read_only=self.read_only)
            except BaseException:
                try:
                    connection.rollback()
                except Exception:
                    raise MySQLError("rollback", "the connection was lost") from None
                healthy = True
                raise
            finally:
                _close_quietly(cursor)
            try:
                connection.commit()
            except Exception as error:
                raise sanitise("commit", error) from None
            healthy = True
        finally:
            self._checkin(connection, healthy=healthy)

    def query(self, sql: str, params: Params = None) -> list[Row]:
        """Run one read in its own transaction."""
        with self.transaction() as transaction:
            return transaction.query(sql, params)

    def execute(self, sql: str, params: Params = None) -> int:
        """Run one statement in its own transaction."""
        with self.transaction() as transaction:
            return transaction.execute(sql, params)

    def insert_batches(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Sequence[object]],
        *,
        batch_size: int = 1_000,
    ) -> int:
        """Insert in bounded batches, one committed transaction per batch."""
        if type(batch_size) is not int or not 1 <= batch_size <= 10_000:
            raise ValueError("batch_size must be from 1 to 10000.")
        written = 0
        for start in range(0, len(rows), batch_size):
            with self.transaction() as transaction:
                written += transaction.insert_many(table, columns, rows[start : start + batch_size])
        return written

    # Introspection -------------------------------------------------------------------

    def server_version(self) -> str:
        return str(self.query("SELECT VERSION()")[0][0])

    def tables(self) -> dict[str, dict[str, int]]:
        """Tables of the current database with estimated rows and bytes."""
        rows = self.query(
            "SELECT TABLE_NAME, TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH "
            "FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() "
            "AND TABLE_TYPE = 'BASE TABLE'"
        )
        return {
            str(name): {
                "rows": as_int(table_rows, default=0),
                "data_bytes": as_int(data, default=0),
                "index_bytes": as_int(index, default=0),
            }
            for name, table_rows, data, index in rows
        }

    def table_exists(self, table: str) -> bool:
        quote_identifier(table)
        rows = self.query(
            "SELECT COUNT(*) FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
            (table,),
        )
        return as_int(rows[0][0]) == 1

    def columns(self, table: str) -> list[tuple[str, str]]:
        """``(name, column_type)`` in ordinal order."""
        quote_identifier(table)
        rows = self.query(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s ORDER BY ORDINAL_POSITION",
            (table,),
        )
        return [(str(name), str(kind).lower()) for name, kind in rows]

    def close(self) -> None:
        with self._lock:
            idle, self._idle = self._idle, []
        for connection in idle:
            _close_quietly(connection)


def _close_quietly(resource: Connection | Cursor) -> None:
    try:
        resource.close()
    except Exception:
        return
