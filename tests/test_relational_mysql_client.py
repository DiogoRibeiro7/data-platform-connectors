"""The MySQL client: sanitised errors, read-only checks, transactions, batches and pooling."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path

import pytest
from data_platform_core.config.environment import default_root

from data_platform_connectors.relational.mysql import client as client_module
from data_platform_connectors.relational.mysql.client import (
    MySQLClient,
    MySQLError,
    ReadOnlyViolation,
    Timeouts,
    as_int,
    is_read_only_statement,
    pymysql_connector,
    quote_identifier,
    sanitise,
)
from data_platform_connectors.relational.tidb.settings import TidbRole, TidbSettings, resolve_tidb

SERVER_TEXT = "Access denied for user 'Ab12Cd34Ef56Gh7.root'@'10.0.0.1' (using password: YES)"


def _resolve(role: TidbRole, *, environ: dict[str, str]) -> TidbSettings:
    return resolve_tidb(role, environ=environ, root=default_root(environ))


class DriverError(Exception):
    """Shaped like a PyMySQL error: ``args == (code, message)``."""


class FakeCursor:
    def __init__(self, connection: FakeConnection) -> None:
        self.connection = connection
        self.rowcount = 0
        self._rows: list[tuple[object, ...]] = []

    def execute(self, query: str, args: object = None) -> int:
        self.connection.log.append(("execute", query, args))
        if self.connection.fail_on and self.connection.fail_on in query:
            raise DriverError(1142, SERVER_TEXT)
        self._rows = list(self.connection.results.pop(0)) if self.connection.results else []
        self.rowcount = len(self._rows) or 1
        return self.rowcount

    def executemany(self, query: str, args: Sequence[Sequence[object]]) -> int:
        self.connection.log.append(("executemany", query, len(args)))
        self.rowcount = len(args)
        return self.rowcount

    def fetchall(self) -> list[tuple[object, ...]]:
        return self._rows

    def close(self) -> None:
        self.connection.log.append(("cursor-close", "", None))


class FakeConnection:
    def __init__(self, name: str = "c1", *, fail_on: str | None = None) -> None:
        self.name = name
        self.fail_on = fail_on
        self.log: list[tuple[str, str, object]] = []
        self.results: list[list[tuple[object, ...]]] = []
        self.closed = False
        self.alive = True

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def begin(self) -> None:
        self.log.append(("begin", "", None))

    def commit(self) -> None:
        self.log.append(("commit", "", None))

    def rollback(self) -> None:
        self.log.append(("rollback", "", None))

    def ping(self, reconnect: bool = False) -> None:
        if not self.alive:
            raise DriverError(2006, "gone away")

    def close(self) -> None:
        self.closed = True


def _client(*connections: FakeConnection, read_only: bool = False) -> MySQLClient:
    queue = list(connections)
    return MySQLClient(lambda: queue.pop(0), read_only=read_only)


def _events(connection: FakeConnection) -> list[str]:
    return [kind for kind, _, _ in connection.log if kind != "cursor-close"]


@pytest.mark.parametrize(
    ("sql", "allowed"),
    [
        ("SELECT 1", True),
        ("  /* note */ select * from t where a = %s;", True),
        ("-- comment\nSHOW TABLES", True),
        ("WITH x AS (SELECT 1) SELECT * FROM x", True),
        ("EXPLAIN SELECT * FROM t", True),
        ("EXPLAIN ANALYZE SELECT * FROM t", True),
        ("EXPLAIN ANALYZE DELETE FROM t", False),
        ("EXPLAIN DELETE FROM t", False),
        # Any whitespace separates words, not only spaces.
        ("EXPLAIN\tANALYZE\tDELETE\tFROM\tt", False),
        ("EXPLAIN\nDELETE\nFROM\nt", False),
        ("EXPLAIN\tSELECT\t1", True),
        ("DESCRIBE\tt", True),
        ("DESCRIBE t", True),
        ("INSERT INTO t VALUES (1)", False),
        ("SELECT 1; DROP TABLE t", False),
        ("SELECT * FROM t FOR UPDATE", False),
        ("SELECT * INTO OUTFILE '/tmp/x' FROM t", False),
        ("WITH x AS (SELECT 1) DELETE FROM t", False),
        ("SET SESSION x = 1", False),
        ("", False),
    ],
)
def test_read_only_statement_check(sql: str, allowed: bool) -> None:
    assert is_read_only_statement(sql) is allowed


def test_errors_carry_codes_never_server_text() -> None:
    error = sanitise("connect", DriverError(1045, SERVER_TEXT))
    assert error.code == 1045
    assert "Ab12Cd34" not in str(error)
    assert "10.0.0.1" not in str(error)
    assert "access denied" in str(error)
    unknown = sanitise("query", DriverError(99999, SERVER_TEXT))
    assert "rejected" in str(unknown) and "Ab12" not in str(unknown)
    assert "network" in str(sanitise("q", ConnectionResetError("peer 10.0.0.1")))
    assert "timed out" in str(sanitise("q", TimeoutError()))


def test_failed_statement_rolls_back_and_hides_the_cause() -> None:
    connection = FakeConnection(fail_on="secret_table")
    client = _client(connection)
    with pytest.raises(MySQLError) as error, client.transaction() as transaction:
        transaction.execute("INSERT INTO secret_table VALUES (1)")
    assert error.value.code == 1142
    assert error.value.__cause__ is None and error.value.__suppress_context__
    assert _events(connection) == ["begin", "execute", "rollback"]
    assert "Ab12" not in str(error.value)


def test_commit_and_pool_reuse() -> None:
    first = FakeConnection("first")
    client = _client(first, FakeConnection("second"))
    first.results = [[(1,)], [(2,)]]
    assert client.query("SELECT 1") == [(1,)]
    assert client.query("SELECT 2") == [(2,)]
    assert _events(first) == ["begin", "execute", "commit", "begin", "execute", "commit"]


def test_broken_idle_connection_is_replaced() -> None:
    first, second = FakeConnection("first"), FakeConnection("second")
    client = _client(first, second)
    client.execute("SELECT 1")
    first.alive = False
    client.execute("SELECT 2")
    assert first.closed
    assert _events(second) == ["begin", "execute", "commit"]


def test_read_only_client_refuses_writes_before_sending() -> None:
    connection = FakeConnection()
    client = _client(connection, read_only=True)
    with pytest.raises(ReadOnlyViolation):
        client.execute("DELETE FROM t")
    with pytest.raises(ReadOnlyViolation):
        client.insert_batches("t", ("a",), [(1,)])
    assert not any(kind == "execute" for kind, _, _ in connection.log)
    assert client.without_statement_check().read_only is False


def test_batches_commit_separately() -> None:
    connection = FakeConnection()
    client = _client(connection)
    rows = [(index, f"v{index}") for index in range(5)]
    assert client.insert_batches("events", ("id", "label"), rows, batch_size=2) == 5
    statements = [entry for entry in connection.log if entry[0] == "executemany"]
    assert [count for _, _, count in statements] == [2, 2, 1]
    assert statements[0][1] == "INSERT INTO `events` (`id`, `label`) VALUES (%s, %s)"
    assert _events(connection).count("commit") == 3
    with pytest.raises(ValueError):
        client.insert_batches("events", ("id",), rows, batch_size=0)


def test_identifiers_are_validated_not_escaped() -> None:
    assert quote_identifier("observations__0123456789ab") == "`observations__0123456789ab`"
    for bad in ("a`b", "a b", "1abc", "", "x" * 65, "t; DROP"):
        with pytest.raises(ValueError):
            quote_identifier(bad)


def test_introspection() -> None:
    connection = FakeConnection()
    client = _client(connection)
    connection.results = [
        [("8.0.11-TiDB-v8.5.3-serverless",)],
        [("t1", 10, 2048, 0), ("t2", None, None, None)],
        [(1,)],
        [("id", "INT"), ("name", "varchar(255)")],
    ]
    assert client.server_version().endswith("serverless")
    assert client.tables() == {
        "t1": {"rows": 10, "data_bytes": 2048, "index_bytes": 0},
        "t2": {"rows": 0, "data_bytes": 0, "index_bytes": 0},
    }
    assert client.table_exists("t1")
    assert client.columns("t1") == [("id", "int"), ("name", "varchar(255)")]


def test_as_int() -> None:
    from decimal import Decimal

    assert as_int(Decimal("12")) == 12
    assert as_int("42") == 42
    assert as_int(None, default=0) == 0
    for bad in (True, 1.5, "x", Decimal("1.5"), None):
        with pytest.raises(MySQLError):
            as_int(bad)


def test_timeouts_and_init_command() -> None:
    command = Timeouts(statement_ms=5_000, lock_wait_seconds=7).init_command()
    assert command == "SET SESSION max_execution_time = 5000, innodb_lock_wait_timeout = 7"
    with pytest.raises(ValueError):
        Timeouts(connect_seconds=0)


def _reader_settings(tmp_path: Path) -> TidbSettings:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.tidb").write_text(
        "TIDB_HOST=gateway01.example-region-1.prod.aws.tidbcloud.com\nTIDB_DATABASE=example_db\n"
        "TIDB_READER_USER=Ab12Cd34Ef56Gh7.dpl_reader\nTIDB_READER_PASSWORD=ReaderSecret1\n",
        encoding="utf-8",
    )
    return _resolve(TidbRole.READER, environ={"DPL_ENV_DIR": str(tmp_path)})


def test_connector_passes_tls_and_timeouts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, object] = {}

    class Driver:
        @staticmethod
        def connect(**kwargs: object) -> FakeConnection:
            captured.update(kwargs)
            return FakeConnection()

    monkeypatch.setattr(client_module, "import_module", lambda name: Driver)
    pymysql_connector(_reader_settings(tmp_path))()
    assert captured["autocommit"] is False
    assert captured["ssl"] is not None
    assert captured["database"] == "example_db"
    assert captured["password"] == "ReaderSecret1"
    assert "max_execution_time" in str(captured["init_command"])


def test_connector_failures_are_sanitised(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    class Driver:
        @staticmethod
        def connect(**kwargs: object) -> FakeConnection:
            raise DriverError(1045, SERVER_TEXT)

    monkeypatch.setattr(client_module, "import_module", lambda name: Driver)
    with pytest.raises(MySQLError) as error:
        pymysql_connector(_reader_settings(tmp_path))()
    assert error.value.code == 1045 and "Ab12" not in str(error.value)
    assert error.value.__cause__ is None

    def missing(name: str) -> object:
        raise ImportError(name)

    monkeypatch.setattr(client_module, "import_module", missing)
    with pytest.raises(MySQLError, match="extras tidb"):
        pymysql_connector(_reader_settings(tmp_path))()
