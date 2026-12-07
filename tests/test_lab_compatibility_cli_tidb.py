"""Byte-equality with data-platform-lab for the CLI support, the configuration CLI and the TiDB CLI.

The prog strings, every message, refusal and sanitised error, the exit codes, the JSON the
commands print and write, and every statement the TiDB CLI sends through PyMySQL must not change
when the lab's ``data-platform-lab config`` and ``data-platform-lab tidb`` start calling these
functions: operators and workflows read that output, and the lab's receipts, reports and ledger
rows are compared with earlier ones. Every expected value below was computed by running the lab's
own code at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src`` with DataExcept 1.2.0)
on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and frozen here. The scenario code is shared:
it is the code that ran against the lab. The commands run against recording stand-ins for
PyMySQL over an in-memory server, never a cluster; a generated password is frozen as its length
and character classes, never as a value. Only argparse's own usage wrapping and choice quoting,
which differ between Python versions, are normalised (``_lines``). This package runs in lab mode:
``DEFAULT_CACHE`` is the lab's research cache, as the lab's root sets it. All inputs are neutral
examples.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import ssl
import string
from collections.abc import Callable, Iterator
from contextlib import chdir, contextmanager, redirect_stderr, redirect_stdout
from datetime import date, datetime
from decimal import Decimal
from functools import partial
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_core import tables as core_tables
from data_platform_core.config import errors as core_errors
from data_platform_core.config import providers as core_providers
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors.cli import config as connectors_config_cli
from data_platform_connectors.cli import support as connectors_cli_support
from data_platform_connectors.cli import tidb as connectors_tidb_cli
from data_platform_connectors.providers import registry as provider_registry
from data_platform_connectors.relational.mysql import client as mysql_client
from data_platform_connectors.relational.mysql import publication as mysql_publication
from data_platform_connectors.relational.tidb import capabilities as connectors_capabilities
from data_platform_connectors.relational.tidb import identities as connectors_identities
from data_platform_connectors.relational.tidb import quota as connectors_quota

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# publishing/cli_support.py, config/cli.py and tidb/cli.py (with the mysql/ and tidb/ modules
# they call, config/providers.py and tables.py) at SOURCE_COMMIT. Each scenario takes
# ``modules``, the modules it drives in the roles the lab's play (``support``, ``config_cli`` and
# ``tidb_cli`` for the three CLI modules; ``client``, ``publication``, ``identities``,
# ``capabilities`` and ``quota``, whose seams a case patches; ``model``, the provider model;
# ``tables`` and ``errors`` for the exceptions a resolver raises), a scratch directory, and
# ``register``, which makes a mapping of providers the registry the configuration CLI and the
# capability report read. PyMySQL is a recording stand-in over an in-memory server; no command
# reaches a network. Every input is a neutral example. A generated password is never logged:
# only its length and character classes.

LONG = 600
"""A logged argument or result whose ``repr`` is longer is logged as its length and SHA-256."""
HOST = "gateway01.example-region-1.prod.aws.tidbcloud.com"
PREFIX = "examplepfx"
DATABASE = "example_db"
TIDB_VERSION = "8.0.11-TiDB-v0.0.0-example"
CLOCK = datetime(2026, 12, 7, 12, 0, 0)
"""What ``datetime.now`` returns in the publication and quota modules (with the given zone)."""
PASSWORDS = {
    "example-admin-password-1": "<TIDB_PASSWORD>",
    "example-writer-password-2": "<TIDB_WRITER_PASSWORD>",
    "example-reader-password-3": "<TIDB_READER_PASSWORD>",
}
TIDB_SETTINGS = {
    "TIDB_HOST": HOST,
    "TIDB_DATABASE": DATABASE,
    "TIDB_USER": f"{PREFIX}.root",
    "TIDB_PASSWORD": "example-admin-password-1",
    "TIDB_WRITER_USER": f"{PREFIX}.dpl_writer",
    "TIDB_WRITER_PASSWORD": "example-writer-password-2",
    "TIDB_READER_USER": f"{PREFIX}.dpl_reader",
    "TIDB_READER_PASSWORD": "example-reader-password-3",
}
SERVER_TEXT = "Access denied for user 'examplepfx.dpl_reader'@'192.0.2.1' (using password: YES)"
"""Server text that a sanitised error must never repeat."""
ACCOUNT = "0123456789abcdef0123456789abcdef"
KEY, SECRET = "1" * 32, "2" * 64
CATALOG = "c" * 64
PARQUET = "0123456789abcdef" * 4
ENVIRONMENT = {"COLUMNS": "100", "PYTHON_COLORS": "0", "NO_COLOR": "1", "FORCE_COLOR": None}
"""Process settings while a command runs: argparse wraps at 100 columns, never in colour."""
_CHOICES = re.compile(r"\(choose from (?P<choices>.*)\)$")


def _lines(text: str) -> list[str]:
    """``text`` as lines, with each argparse usage on one line and invalid choices unquoted.

    Python 3.13 wraps a long usage differently from 3.11 and 3.12, and Python 3.12 stopped
    quoting the choices of an invalid-choice error. Neither comes from the CLIs, so neither is
    frozen; every other character is.
    """
    lines: list[str] = []
    usage = False
    for line in text.splitlines():
        if usage and line.startswith(" "):
            lines[-1] = f"{lines[-1]} {line.strip()}"
            continue
        usage = line.startswith("usage: ")
        match = _CHOICES.search(line) if "invalid choice: " in line else None
        if match is not None:
            line = f"{line[: match.start('choices')]}{match['choices'].replace(chr(39), '')})"
        lines.append(line)
    return lines


class _Log:
    """Every call made on a stand-in and every outcome, in order, as strings.

    Each key of ``hidden`` is replaced by its value in everything logged.
    """

    def __init__(self) -> None:
        self.log: list[str] = []
        self.hidden: dict[str, str] = dict(PASSWORDS)

    def scrub(self, text: str) -> str:
        for value, placeholder in self.hidden.items():
            text = text.replace(value, placeholder)
        return text

    def shown(self, value: Any) -> str:
        text = self.scrub(repr(value))
        if len(text) <= LONG:
            return text
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        return f"<{len(text)} characters, sha256 {digest}>"

    def add(self, line: str) -> None:
        self.log.append(self.scrub(line))

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        shown = [self.shown(item) for item in args]
        shown += [f"{key}={self.shown(item)}" for key, item in kwargs.items()]
        self.add(f"{name}({', '.join(shown)})")


def _outcome(function: Callable[[], Any]) -> str:
    """What ``function()`` returned or raised, as one line."""
    try:
        result = function()
    except Exception as error:
        return f"raised {type(error).__name__}: {error}"
    return f"returned {result!r}"


class _Shown:
    """A recorded value whose ``repr`` is ``text``."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


def _tls(value: Any) -> Any:
    """A TLS context as its settings (an ``ssl.SSLContext`` has no stable repr); else ``value``."""
    if not isinstance(value, ssl.SSLContext):
        return value
    return _Shown(
        f"SSLContext(protocol={value.protocol.name}, "
        f"minimum_version={value.minimum_version.name}, "
        f"check_hostname={value.check_hostname}, verify_mode={value.verify_mode.name})"
    )


def _home(path: Any) -> str:
    """A path under the home directory as ``~/<posix path>``; any other path as it is."""
    try:
        return "~/" + Path(path).relative_to(Path.home()).as_posix()
    except ValueError:
        return Path(path).as_posix()


# A recording stand-in for PyMySQL and an in-memory TiDB behind it.


class _DriverError(Exception):
    """Shaped like a PyMySQL error: ``args == (code, message)``."""


ROLES = {"root": "admin", "dpl_writer": "writer", "dpl_reader": "reader"}
WRITES = {"CREATE", "INSERT", "ALTER", "GRANT", "DROP", "UPDATE", "DELETE"}
LEDGER = "dpl_publications"
DEFAULT_ANSWERS: list[tuple[str, Any]] = [
    ("SELECT 6 * 7, DATABASE()", [(42, DATABASE)]),
    ("DATA_LENGTH + INDEX_LENGTH), 0) FROM information_schema.TABLES", [(1_048_576,)]),
    ("FROM information_schema.TIFLASH_REPLICA r JOIN", [(0,)]),
    ("FROM information_schema.PROCESSLIST", [(3,)]),
]
PLANS = {
    "tikv": [
        ("Sort_5", "2.00", "root", "", "example.observations.geo"),
        ("HashAgg_10", "2.00", "root", "", "group by:example.observations.geo"),
        ("TableReader_11", "2.00", "root", "", "data:HashAgg_6"),
        ("TableFullScan_9", "3.00", "cop[tikv]", "table:observations", "keep order:false"),
    ],
    "tiflash": [
        ("Sort_5", "2.00", "root", "", "example.observations.geo"),
        ("TableReader_30", "2.00", "root", "", "MppVersion: 2, data:ExchangeSender_29"),
        ("ExchangeSender_29", "2.00", "mpp[tiflash]", "", "ExchangeType: PassThrough"),
        ("TableFullScan_25", "3.00", "mpp[tiflash]", "table:observations", "keep order:false"),
    ],
}


class _Server:
    """Users, tables, TiFlash replicas and the ledger; answers what the TiDB commands send.

    A statement is first matched against ``answers``: the first ``(text, item)`` whose text
    occurs in ``"<connection> <statement>"`` answers it with ``item``, rows or an exception to
    raise. The reader is refused every write, with server text naming its user.
    """

    def __init__(self, log: _Log, answers: list[tuple[str, Any]] | None = None) -> None:
        self.log = log
        self.answers = [*(answers or []), *DEFAULT_ANSWERS]
        self.users: dict[str, list[str]] = {}
        self.tables: dict[str, tuple[list[tuple[str, str]], list[tuple[Any, ...]]]] = {}
        self.replicas: dict[str, tuple[int, str, int]] = {}

    def grants(self, user: str) -> list[str]:
        if user in self.users:
            return self.users[user]
        role = ROLES.get(user.rsplit(".", 1)[-1], "")
        if role == "admin":
            return [f"GRANT ALL PRIVILEGES ON *.* TO '{user}'@'%' WITH GRANT OPTION"]
        privileges = "SELECT" if role == "reader" else "SELECT,INSERT,CREATE,ALTER,INDEX"
        return [
            f"GRANT USAGE ON *.* TO '{user}'@'%'",
            f"GRANT {privileges} ON `{DATABASE}`.* TO '{user}'@'%'",
        ]

    def run(self, name: str, user: str, sql: str, params: Any) -> list[tuple[Any, ...]]:
        key = f"{name} {sql}"
        for text, item in self.answers:
            if text in key:
                if isinstance(item, BaseException):
                    raise item
                return [tuple(row) for row in item]
        first = sql.split(None, 1)[0].upper()
        if name == "reader" and first in WRITES:
            raise _DriverError(1142, f"{first} command denied to user '{user}'@'192.0.2.1'")
        if sql == "SELECT 1":
            return [(1,)]
        if sql == "SELECT VERSION()":
            return [(TIDB_VERSION,)]
        if sql.startswith("SHOW STATUS"):
            return [("Ssl_cipher", "TLS_AES_128_GCM_SHA256"), ("Ssl_version", "TLSv1.3")]
        if sql == "SHOW GRANTS":
            return [(grant,) for grant in self.grants(user)]
        if sql.startswith("SHOW GRANTS FOR"):
            if params[0] not in self.users:
                raise _DriverError(1141, f"There is no such grant defined for user '{params[0]}'")
            return [(grant,) for grant in self.users[params[0]]]
        if sql.startswith(("CREATE USER", "ALTER USER")):
            self.users.setdefault(params[0], [f"GRANT USAGE ON *.* TO '{params[0]}'@'%'"])
            return []
        if sql.startswith("GRANT "):
            privileges, target = sql[len("GRANT ") :].split(" TO ")[0].split(" ON ")
            self.users[params[0]].append(f"GRANT {privileges} ON {target} TO '{params[0]}'@'%'")
            return []
        if "FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME" in sql:
            return [(int(params[0] in self.tables),)]
        if "FROM information_schema.COLUMNS" in sql:
            return list(self.tables[params[0]][0]) if params[0] in self.tables else []
        if sql.startswith("CREATE TABLE IF NOT EXISTS"):
            self.tables.setdefault(LEDGER, ([], []))
            return []
        if sql.startswith("CREATE TABLE "):
            table = sql.split("`", 2)[1]
            columns = []
            for line in sql.split("\n")[1:-1]:
                match = re.fullmatch(r"\s*`(\w+)` (.+?)( NOT NULL)?,?", line)
                if match is not None:
                    columns.append((match.group(1), match.group(2).lower()))
            self.tables[table] = (columns, [])
            return []
        if sql.startswith(f"INSERT INTO `{LEDGER}`"):
            self.tables[LEDGER][1].append(tuple(params))
            return []
        if sql.startswith("SELECT `dataset_id`, `parquet_sha256`"):
            ledger = self.tables.get(LEDGER, ([], []))[1]
            return [row for row in ledger if row[:2] == tuple(params)]
        if sql.startswith("SELECT AVAILABLE, PROGRESS"):
            replica = self.replicas.get(params[0])
            return [] if replica is None else [replica[:2]]
        if sql.startswith("SELECT REPLICA_COUNT"):
            replica = self.replicas.get(params[0])
            return [] if replica is None else [(replica[2],)]
        if sql.startswith("ALTER TABLE") and sql.endswith("SET TIFLASH REPLICA 1"):
            self.replicas[sql.split("`", 2)[1]] = (1, "1", 1)
            return []
        if sql.startswith("EXPLAIN "):
            return list(PLANS["tiflash" if "(TIFLASH[" in sql else "tikv"])
        aggregate = re.search(r"\*/ `(\w+)`, COUNT\(\*\), SUM\(`(\w+)`\) FROM `(\w+)`", sql)
        if aggregate is not None:
            group, measure, table = aggregate.groups()
            columns, rows = self.tables[table]
            names = [column for column, _ in columns]
            totals: dict[Any, list[Any]] = {}
            for row in rows:
                total = totals.setdefault(row[names.index(group)], [0, None])
                total[0] += 1
                value = row[names.index(measure)]
                if value is not None:
                    total[1] = value if total[1] is None else total[1] + value
            return [(value, *totals[value]) for value in sorted(totals)]
        read = re.fullmatch(r"SELECT (.+) FROM `(\w+)`", sql)
        if read is not None and read.group(2) in self.tables:
            return list(self.tables[read.group(2)][1])
        return []


class _Cursor:
    """A cursor of a :class:`_Connection`: each statement is logged, then answered."""

    def __init__(self, connection: _Connection) -> None:
        self.connection = connection
        self.rowcount = -1
        self.rows: list[tuple[Any, ...]] = []

    def execute(self, query: str, args: Any = None) -> int:
        connection = self.connection
        connection.server.log.record(f"{connection.name}.execute", query, args)
        self.rows = connection.server.run(connection.name, connection.user, query, args)
        self.rowcount = len(self.rows)
        return self.rowcount

    def executemany(self, query: str, args: Any) -> int:
        connection = self.connection
        connection.server.log.record(f"{connection.name}.executemany", query, args)
        table = query.split("`", 2)[1]
        if connection.name == "reader":
            raise _DriverError(1142, f"INSERT command denied to user '{connection.user}'")
        self.connection.server.tables[table][1].extend(tuple(row) for row in args)
        self.rowcount = len(args)
        return self.rowcount

    def fetchall(self) -> tuple[tuple[Any, ...], ...]:
        return tuple(self.rows)

    def close(self) -> None:
        return None


class _Connection:
    """A PyMySQL connection as the user it was opened for; logs rollbacks and closing."""

    def __init__(self, server: _Server, user: str) -> None:
        self.server = server
        self.user = user
        self.name = ROLES.get(user.rsplit(".", 1)[-1], user)

    def cursor(self) -> _Cursor:
        return _Cursor(self)

    def begin(self) -> None:
        return None

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        self.server.log.record(f"{self.name}.rollback")

    def ping(self, reconnect: bool = True) -> None:
        return None

    def close(self) -> None:
        self.server.log.record(f"{self.name}.close")


class _PyMySQL:
    """The ``pymysql`` module: ``connect`` logs its arguments, then connects to the server."""

    def __init__(self, server: _Server, failure: Exception | None = None) -> None:
        self.server = server
        self.failure = failure

    def connect(self, **kwargs: Any) -> _Connection:
        shown = {key: _tls(item) for key, item in kwargs.items()}
        self.server.log.record("pymysql.connect", **shown)
        if self.failure is not None:
            raise self.failure
        return _Connection(self.server, kwargs["user"])


class _Time:
    """A stand-in for :mod:`time`: ``sleep`` is logged and moves the clock on at once."""

    def __init__(self, log: _Log) -> None:
        self.log = log
        self.now = 100.0

    def perf_counter(self) -> float:
        self.now += 0.0015
        return self.now

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.log.record("time.sleep", seconds)
        self.now += seconds


class _ClockType(type):
    """Instances of the real ``datetime`` count as instances of the stand-in."""

    def __instancecheck__(cls, instance: Any) -> bool:
        return isinstance(instance, datetime)


class _Clock(metaclass=_ClockType):
    """A stand-in for the ``datetime`` class: ``now`` is :data:`CLOCK`, in the given zone."""

    @staticmethod
    def now(tz: Any = None) -> datetime:
        return CLOCK.replace(tzinfo=tz)

    fromisoformat = staticmethod(datetime.fromisoformat)


def _shape(value: str) -> str:
    """A password as its length and character classes, never its value."""
    classes = [
        name
        for name, members in (
            ("lower", string.ascii_lowercase),
            ("upper", string.ascii_uppercase),
            ("digit", string.digits),
        )
        if any(char in members for char in value)
    ]
    others = sum(char not in string.ascii_letters + string.digits for char in value)
    return f"{len(value)} characters; {', '.join(classes)}; {others} others"


@contextmanager
def _patched(*patches: tuple[Any, str, Any]) -> Iterator[None]:
    """Set each ``(owner, name, value)``, and the process settings of :data:`ENVIRONMENT`."""
    saved = [(owner, name, getattr(owner, name)) for owner, name, _ in patches]
    environment = {name: os.environ.get(name) for name in ENVIRONMENT}
    for owner, name, value in patches:
        setattr(owner, name, value)
    for name, value in ENVIRONMENT.items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value
    try:
        yield
    finally:
        for owner, name, value in reversed(saved):
            setattr(owner, name, value)
        for name, value in environment.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


class _Run:
    """One TiDB or configuration case: a server, a root directory and the commands run there."""

    def __init__(
        self,
        modules: Any,
        root: Path,
        *,
        answers: list[tuple[str, Any]] | None = None,
        driver: str = "installed",
        failure: Exception | None = None,
        files: dict[str, str] | None = None,
    ) -> None:
        self.modules = modules
        self.root = root.absolute()
        self.log = _Log()
        self.server = _Server(self.log, answers)
        self.pymysql = None if driver == "missing" else _PyMySQL(self.server, failure)
        self.generated: list[str] = []
        self.original_generator: Callable[..., Any] = modules.identities.generate_password
        root.mkdir(parents=True)
        (root / ".env.example").write_text("", encoding="utf-8")
        for name, text in (files or {}).items():
            (root / name).write_bytes(text.encode("utf-8"))

    def import_module(self, name: str) -> Any:
        self.log.record("import_module", name)
        if self.pymysql is None:
            raise ModuleNotFoundError(f"No module named {name!r}")
        return self.pymysql

    def generate_password(self, *args: Any, **kwargs: Any) -> str:
        value = str(self.original_generator(*args, **kwargs))
        self.generated.append(value)
        self.log.hidden[value] = f"<generated password {len(self.generated)}: {_shape(value)}>"
        return value

    def scrub(self, text: str) -> str:
        for root in {self.root, self.root.resolve()}:
            for form in (str(root), json.dumps(str(root))[1:-1]):
                text = text.replace(form, "<root>")
        return self.log.scrub(text)

    def argument(self, item: str) -> str:
        """``item`` scrubbed, with a path under the root in POSIX form."""
        text = self.scrub(item)
        return text.replace("\\", "/") if text.startswith("<root>") else text

    def command(self, main: Any, argv: list[str], environ: dict[str, str]) -> dict[str, Any]:
        """Run ``main(argv, environ=environ)`` in the root: calls, exit, output and new files."""
        modules = self.modules
        before = {path for path in self.root.rglob("*") if path.is_file()}
        texts = {path: path.read_bytes() for path in before}
        stdout, stderr = io.StringIO(), io.StringIO()
        start = len(self.log.log)
        status: Any = 0
        patches = (
            (modules.client, "import_module", self.import_module),
            (modules.identities, "generate_password", self.generate_password),
            (modules.tidb_cli, "time", _Time(self.log)),
            (modules.capabilities, "time", _Time(self.log)),
            (modules.publication, "datetime", _Clock),
            (modules.quota, "datetime", _Clock),
        )
        with _patched(*patches), chdir(self.root), redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                main(argv, environ=environ)
            except SystemExit as error:
                status = error.code
            except Exception as error:
                status = f"raised {type(error).__name__}: {error}"
        files = {
            path.relative_to(self.root).as_posix(): self.scrub(path.read_text(encoding="utf-8"))
            for path in sorted(self.root.rglob("*"))
            if path.is_file() and (path not in before or path.read_bytes() != texts[path])
        }
        report: dict[str, Any] = {
            "argv": [self.argument(item) for item in argv],
            "calls": self.log.log[start:],
            "exit": self.scrub(status) if isinstance(status, str) else status,
            "stdout": _lines(self.scrub(stdout.getvalue())),
        }
        if stderr.getvalue():
            report["stderr"] = _lines(self.scrub(stderr.getvalue()))
        if files:
            report["files"] = {name: text.splitlines() for name, text in files.items()}
        return report


# Providers, in the classes of ``model``: neutral examples of what a deployment registers.


def deployed_tidb(model: Any) -> Any:
    """A deployment's TiDB Cloud Starter provider: operational, some evidence verified."""
    capability, evidence = model.Capability, model.Evidence
    pricing = "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/"
    limits = "https://docs.pingcap.com/tidbcloud/serverless-limitations/"
    quota = model.Quota
    return model.Provider(
        provider_id="tidb-starter",
        supplier="PingCAP",
        service="TiDB Cloud Starter (MySQL-compatible, distributed) example-cluster",
        plan="Starter with an example spending limit",
        env_file=".env.tidb",
        capabilities={
            capability.RELATIONAL_SQL: evidence.VERIFIED,
            capability.TRANSACTIONS: evidence.VERIFIED,
            capability.JSON_DOCUMENTS: evidence.VERIFIED,
            capability.VECTOR_SIMILARITY: evidence.VERIFIED,
            capability.VECTOR_INDEX: evidence.VERIFIED,
            capability.COLUMNAR_ANALYTICS: evidence.DOCUMENTED,
            capability.FULL_TEXT_SEARCH: evidence.DOCUMENTED,
            capability.DOCUMENT_STORE: evidence.UNSUPPORTED,
        },
        quotas=(
            quota(
                "row-storage",
                5 * model.GIB,
                "bytes",
                "instant",
                "instance",
                pricing,
                "Free allowance for each of the first five instances.",
            ),
            quota(
                "columnar-storage",
                5 * model.GIB,
                "bytes",
                "instant",
                "instance",
                pricing,
                "TiFlash replicas; Starter keeps two replicas of each table.",
            ),
            quota(
                "request-units",
                50_000_000,
                "request-units",
                "month",
                "instance",
                pricing,
                "New connections are refused when exhausted at $0.",
            ),
            quota("connections", 400, "connections", "instant", "instance", limits),
        ),
        spending_guard="An example guard: the spending limit stays at $0.",
        docs="https://example.org/docs/tidb.html",
        category="relational",
        engine="tidb",
        status=model.ProviderStatus.OPERATIONAL,
        auth="TLS with a user and password per role",
        credential_references=(
            "TIDB_WRITER_USER",
            "TIDB_WRITER_PASSWORD",
            "TIDB_READER_USER",
            "TIDB_READER_PASSWORD",
        ),
    )


def example_store(model: Any) -> Any:
    """A deployment's object store: operational, with one storage quota."""
    capability, evidence = model.Capability, model.Evidence
    return model.Provider(
        provider_id="example-store",
        supplier="Example Supplier",
        service="Example Object Storage example-bucket",
        plan="Free",
        env_file=".env.r2",
        capabilities={
            capability.OBJECT_STORAGE: evidence.VERIFIED,
            capability.VECTOR_INDEX: evidence.DOCUMENTED,
            capability.RELATIONAL_SQL: evidence.UNSUPPORTED,
        },
        quotas=(
            model.Quota(
                "storage",
                10 * model.GB,
                "bytes",
                "month",
                "account",
                "https://example.org/pricing",
                "Average stored bytes over the month.",
            ),
            model.Quota(
                "class-a-operations",
                1_000_000,
                "operations",
                "month",
                "account",
                "https://example.org/pricing",
            ),
        ),
        spending_guard="",
        docs="https://example.org/docs/storage.html",
        category="object-storage",
        engine="s3",
        status=model.ProviderStatus.OPERATIONAL,
        auth="access keys per role",
        credential_references=("DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"),
    )


def example_inactive(model: Any) -> Any:
    """A provider prepared but never contacted: registered, documented, offering nothing."""
    capability, evidence = model.Capability, model.Evidence
    return model.Provider(
        provider_id="example-inactive",
        supplier="Example Supplier",
        service="Example Search",
        plan="Free",
        env_file=None,
        capabilities={capability.VECTOR_INDEX: evidence.DOCUMENTED},
        quotas=(),
        spending_guard="",
        docs="https://example.org/docs/search.html",
        category="search",
        engine="example",
        status=model.ProviderStatus.INACTIVE,
    )


def providers(model: Any) -> dict[str, Any]:
    made = (deployed_tidb(model), example_store(model), example_inactive(model))
    return {item.provider_id: item for item in made}


# The shared CLI support: constants, output, pins, the resolver and the large-table rule.

SOURCE_ROWS: tuple[tuple[Any, ...], ...] = (
    ("AAA", 2020, 1.5),
    ("AAA", 2021, 2.5),
    ("BBB", 2020, None),
    ("BBB", 2021, 4.0),
    ("CCC", 2020, -0.5),
)


def _source(modules: Any, **changes: Any) -> Any:
    arguments: dict[str, Any] = {
        "dataset_id": "example-dataset.observations",
        "name": "observations",
        "columns": (("geo", "VARCHAR"), ("year", "INTEGER"), ("value", "DOUBLE")),
        "keys": ("geo", "year"),
        "catalog_sha256": CATALOG,
        "parquet_sha256": PARQUET,
        "rows": SOURCE_ROWS,
        **changes,
    }
    return modules.tables.SourceTable(**arguments)


class _Resolver:
    """A source resolver: logs its arguments, then returns ``result`` or raises it."""

    def __init__(self, log: _Log, root: Path, result: Any) -> None:
        self.log = log
        self.root = root
        self.result = result

    def __call__(
        self,
        dataset_id: str,
        catalog_sha256: str,
        parquet_sha256: str,
        *,
        backend: str,
        cache_root: Path,
        environ: Any,
        root: Path | None,
    ) -> Any:
        self.log.record(
            "resolver",
            dataset_id,
            catalog_sha256,
            parquet_sha256,
            backend=backend,
            cache_root=_Shown(_home(cache_root)),
            environ=sorted(environ) if environ is not None else None,
            root=_Shown(
                "None"
                if root is None
                else "<root>"
                if root.resolve() == self.root.resolve()
                else "other"
            ),
        )
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


@contextmanager
def _resolver(modules: Any, resolver: Any) -> Iterator[None]:
    previous = modules.support.install_source_resolver(resolver)
    try:
        yield
    finally:
        modules.support.install_source_resolver(previous)


def _parsed(parser: Any, argv: list[str]) -> dict[str, Any]:
    """The namespace ``parser`` makes of ``argv``, or its exit status and error output."""
    stdout, stderr = io.StringIO(), io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        try:
            namespace = vars(parser.parse_args(argv))
        except SystemExit as error:
            return {
                "exit": error.code,
                "stdout": _lines(stdout.getvalue()),
                "stderr": _lines(stderr.getvalue()),
            }
    return {
        key: _home(value) if isinstance(value, Path) else value
        for key, value in sorted(namespace.items())
    }


def cli_support(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """Every helper the provider CLIs share."""
    support = modules.support
    cases: dict[str, Any] = {
        "constants": {
            "EXIT_CONFIGURATION": support.EXIT_CONFIGURATION,
            "EXIT_DATABASE": support.EXIT_DATABASE,
            "EXIT_REJECTED": support.EXIT_REJECTED,
            "LARGE_BYTES": support.LARGE_BYTES,
            "LARGE_ROWS": support.LARGE_ROWS,
            "DEFAULT_CACHE": _home(support.DEFAULT_CACHE),
            "Rejected": [cls.__name__ for cls in support.Rejected.__mro__],
        }
    }
    payload = {
        "status": "valid",
        "b": [None, True, 1.5, "é"],
        "a": {"z": PurePosixPath("cache/x.parquet"), "c": Decimal("1.50"), "d": date(2026, 1, 2)},
        "nested": {"empty": {}, "list": []},
    }
    root.mkdir(parents=True)
    emitted = {}
    for name, output in (("stdout", None), ("and a file", root / "reports" / "nested" / "r.json")):
        stdout = io.StringIO()
        with redirect_stdout(stdout):
            support.emit(payload, output)
        emitted[name] = {
            "stdout": stdout.getvalue(),
            "file": None if output is None else output.read_text(encoding="utf-8"),
        }
    cases["emit"] = emitted
    cases["in_github_actions"] = {
        repr(environ): support.in_github_actions(environ)
        for environ in (
            {"GITHUB_ACTIONS": "true"},
            {"GITHUB_ACTIONS": "True"},
            {"GITHUB_ACTIONS": "1"},
            {"GITHUB_ACTIONS": ""},
            {"CI": "true"},
            {},
        )
    }
    pins = ["--dataset", "example-dataset.observations", "--catalog", CATALOG, "--parquet", PARQUET]
    parsed: dict[str, Any] = {}
    with _patched():
        parser = argparse.ArgumentParser(prog="example pins", allow_abbrev=False)
        support.add_pin_arguments(parser)
        parsed["help"] = _lines(parser.format_help())
        for name, argv in (
            ("defaults", pins),
            ("r2 and a cache root", [*pins, "--backend", "r2", "--cache-root", "cache/research"]),
            ("missing parquet pin", pins[:4]),
            ("unknown backend", [*pins, "--backend", "s3"]),
            ("abbreviation", ["--data", "x", "--catalog", CATALOG, "--parquet", PARQUET]),
        ):
            parsed[name] = _parsed(parser, argv)
    cases["add_pin_arguments"] = parsed
    large: dict[str, Any] = {}
    for size, rows in (
        (0, 0),
        (support.LARGE_BYTES, 0),
        (support.LARGE_BYTES + 1, 0),
        (0, support.LARGE_ROWS),
        (0, support.LARGE_ROWS + 1),
    ):
        large[f"{size} bytes, {rows} rows"] = support.is_large(
            SimpleNamespace(rows=range(rows)), size
        )
    cases["is_large"] = large
    log = _Log()
    args = argparse.Namespace(
        dataset="example-dataset.observations",
        catalog=CATALOG,
        parquet=PARQUET,
        backend="r2",
        cache_root=Path("cache"),
    )
    previous = support.install_source_resolver(None)
    try:
        log.add(f"without a resolver: {_outcome(partial(support.pinned_source, args, {}, None))}")
        first = _Resolver(log, root, (_source(modules), 4096))
        log.add(f"installed, replacing {support.install_source_resolver(first)!r}")
        returned = support.pinned_source(args, {"A": "1"}, root)
        log.add(f"returned {returned[0].dataset_id!r}, {returned[1]!r}")
        second = _Resolver(
            log, root, modules.tables.PublicationError("Expected a complete SHA-256.")
        )
        log.add(f"replaced the first: {support.install_source_resolver(second) is first}")
        log.add(f"refused: {_outcome(partial(support.pinned_source, args, None, None))}")
        log.add(f"removed the second: {support.install_source_resolver(None) is second}")
    finally:
        support.install_source_resolver(previous)
    cases["pinned_source"] = log.log
    return cases


# The configuration CLI: files, checks, roles, providers and quotas.

R2_FILES = {
    ".env": "SHARED_SETTING=1\nEMPTY_SETTING=\n",
    ".env.r2": (
        f"R2_ACCOUNT_ID={ACCOUNT}\nDPL_CURATED_BUCKET=example-curated\n"
        f"DPL_CURATED_ACCESS_KEY_ID={KEY}\nDPL_CURATED_SECRET_ACCESS_KEY={SECRET}\n"
        "PRESENT=1\n"
    ),
    ".env.tidb": f"TIDB_HOST={HOST}\nTIDB_DATABASE={DATABASE}\n",
    ".env.local": "LOCAL_ONLY=1\n",
}
MEASUREMENTS: dict[str, Any] = {
    "valid": [
        {
            "provider": "example-store",
            "metric": "storage",
            "value": 8.6e9,
            "unit": "bytes",
            "method": "bucket metrics",
            "measured_at": "2026-12-06T00:00:00Z",
        },
        {
            "provider": "tidb-starter",
            "metric": "row-storage",
            "value": 2_000_000,
            "unit": "bytes",
            "method": "information_schema",
            "basis": "estimated",
        },
        {
            "provider": "tidb-starter",
            "metric": "connections",
            "value": None,
            "unit": "connections",
            "method": "not measured",
            "measured_at": 7,
        },
    ],
    "unknown provider": [
        {"provider": "nowhere", "metric": "storage", "value": 1, "unit": "bytes", "method": "m"}
    ],
    "unknown metric": [
        {
            "provider": "example-store",
            "metric": "egress",
            "value": 1,
            "unit": "bytes",
            "method": "m",
        }
    ],
    "wrong unit": [
        {"provider": "example-store", "metric": "storage", "value": 1, "unit": "GB", "method": "m"}
    ],
    "negative": [
        {
            "provider": "example-store",
            "metric": "storage",
            "value": -1,
            "unit": "bytes",
            "method": "m",
        }
    ],
    "duplicate": [
        {
            "provider": "example-store",
            "metric": "storage",
            "value": 1,
            "unit": "bytes",
            "method": "m",
        },
        {
            "provider": "example-store",
            "metric": "storage",
            "value": 2,
            "unit": "bytes",
            "method": "m",
        },
    ],
    "not a list": {"provider": "example-store"},
    "not an object": [["example-store", "storage"]],
    "boolean value": [
        {
            "provider": "example-store",
            "metric": "storage",
            "value": True,
            "unit": "bytes",
            "method": "m",
        }
    ],
    "text value": [
        {
            "provider": "example-store",
            "metric": "storage",
            "value": "1",
            "unit": "bytes",
            "method": "m",
        }
    ],
    "missing method": [
        {"provider": "example-store", "metric": "storage", "value": 1, "unit": "bytes"}
    ],
    "empty unit": [
        {"provider": "example-store", "metric": "storage", "value": 1, "unit": "", "method": "m"}
    ],
    "unknown basis": [
        {
            "provider": "example-store",
            "metric": "storage",
            "value": 1,
            "unit": "bytes",
            "method": "m",
            "basis": "guessed",
        }
    ],
}


def config_cli(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """The configuration commands, with three neutral providers registered."""
    register(providers(modules.model))
    main = modules.config_cli.main
    cases: dict[str, Any] = {}
    index = 0

    def case(
        argv: list[str], environ: dict[str, str] | None = None, **options: Any
    ) -> dict[str, Any]:
        nonlocal index
        index += 1
        run = _Run(modules, root / f"config-{index}", **options)
        chosen = {"DPL_ENV_DIR": str(run.root)} if environ is None else environ
        return run.command(main, argv, chosen)

    cases["help"] = case(["--help"])
    cases["no operation"] = case([])
    cases["roles"] = case(["roles"])
    cases["files"] = case(["files"], files=R2_FILES)
    cases["files for providers"] = case(
        ["files", "--provider", "r2", "--provider", "tidb", "--provider", "neon"], files=R2_FILES
    )
    cases["files, DPL_ENV_DIR is not a directory"] = case(
        ["files"], {"DPL_ENV_DIR": "missing-directory"}
    )
    cases["check, a role"] = case(
        ["check", "--role", "curated-publish", "--no-legacy"], files=R2_FILES
    )
    cases["check, a role with a bucket and endpoint"] = case(
        [
            "check",
            "--role",
            "curated-read",
            "--bucket",
            "example-other",
            "--endpoint",
            f"https://{ACCOUNT}.r2.cloudflarestorage.com",
        ],
        files=R2_FILES,
    )
    cases["check, least privilege refused"] = case(
        ["check", "--role", "curated-read", "--require-least-privilege"], files=R2_FILES
    )
    cases["check, an invalid bucket"] = case(
        ["check", "--role", "curated-read", "--bucket", "Example_Bucket"], files=R2_FILES
    )
    cases["check, missing settings"] = case(["check", "--role", "raw-mirror-read"], {})
    cases["check, names"] = case(
        ["check", "--names", "PRESENT", "SHARED_SETTING", "--provider", "r2"], files=R2_FILES
    )
    cases["check, names missing"] = case(
        ["check", "--names", "PRESENT", "ABSENT", "EMPTY_SETTING", "--provider", "r2"],
        files=R2_FILES,
    )
    cases["check, a role and names"] = case(
        ["check", "--role", "curated-read", "--names", "PRESENT"]
    )
    cases["check, an unknown role"] = case(["check", "--role", "curated-write"])
    cases["providers"] = case(["providers"])
    for capability in ("vector-index", "object-storage", "relational-sql", "document-store"):
        cases[f"providers offering {capability}"] = case(["providers", "--capability", capability])
    cases["quota, nothing measured"] = case(["quota"])
    for name, records in MEASUREMENTS.items():
        files = {"usage.json": json.dumps(records)}
        argv = ["quota", "--measurements", "<root>/usage.json"]
        index += 1
        run = _Run(modules, root / f"config-{index}", files=files)
        argv[2] = str(run.root / "usage.json")
        cases[f"quota, measurements: {name}"] = run.command(
            main, argv, {"DPL_ENV_DIR": str(run.root)}
        )
    index += 1
    run = _Run(
        modules, root / f"config-{index}", files={"usage.json": json.dumps(MEASUREMENTS["valid"])}
    )
    argv = ["quota", "--measurements", str(run.root / "usage.json"), "--provider", "tidb-starter"]
    cases["quota for one provider"] = run.command(main, argv, {})
    cases["quota, an unreadable file"] = case(["quota", "--measurements", "missing.json"])
    index += 1
    run = _Run(modules, root / f"config-{index}", files={"usage.json": "[{"})
    cases["quota, invalid JSON"] = run.command(
        main, ["quota", "--measurements", str(run.root / "usage.json")], {}
    )
    cases["quota, an unregistered provider"] = case(["quota", "--provider", "example-other"])
    register({})
    cases["providers, nothing registered"] = case(["providers"])
    cases["quota, nothing registered"] = case(["quota"])
    return cases


# The TiDB CLI against the in-memory server, with a recording resolver for the pins.


def _tidb_files(**changes: str | None) -> dict[str, str]:
    settings = {**TIDB_SETTINGS, **changes}
    return {
        ".env.tidb": "".join(
            f"{key}={value}\n" for key, value in settings.items() if value is not None
        )
    }


def tidb_cli(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """Every TiDB command: checks, connections, identities, probes, publication and quotas."""
    register(providers(modules.model))
    main = modules.tidb_cli.main
    cases: dict[str, Any] = {}
    index = 0
    pins = ["--dataset", "example-dataset.observations", "--catalog", CATALOG, "--parquet", PARQUET]
    pins += ["--cache-root", "cache"]

    def run(**options: Any) -> _Run:
        nonlocal index
        index += 1
        options.setdefault("files", _tidb_files())
        return _Run(modules, root / f"tidb-{index}", **options)

    def env(context: _Run, **extra: str) -> dict[str, str]:
        return {"DPL_ENV_DIR": str(context.root), **extra}

    def once(argv: list[str], **options: Any) -> dict[str, Any]:
        extra = options.pop("environ", {})
        context = run(**options)
        return context.command(main, argv, env(context, **extra))

    def resolved(context: _Run, argv: list[str], result: Any, **extra: str) -> dict[str, Any]:
        with _resolver(modules, _Resolver(context.log, context.root, result)):
            return context.command(main, argv, env(context, **extra))

    source = _source(modules)
    cases["help"] = once(["--help"])
    cases["publish help"] = once(["publish", "--help"])
    cases["no command"] = once([])
    cases["check, writer"] = once(["check", "--role", "writer"])
    cases["check, admin"] = once(["check", "--role", "admin"])
    cases["check, reader missing"] = once(
        ["check", "--role", "reader"],
        files=_tidb_files(TIDB_READER_USER=None, TIDB_READER_PASSWORD=None),
    )
    cases["check, invalid host and user"] = once(
        ["check", "--role", "writer"],
        files=_tidb_files(TIDB_HOST="not a host", TIDB_WRITER_USER="no prefix"),
    )
    cases["check, loopback without TLS"] = once(
        ["check", "--role", "reader"],
        files=_tidb_files(
            TIDB_HOST="127.0.0.1",
            TIDB_PORT="4001",
            TIDB_SSL_VERIFY_CERT="false",
            TIDB_SSL_VERIFY_IDENTITY="false",
        ),
    )
    cases["check, an unknown role"] = once(["check", "--role", "owner"])
    cases["connect, reader"] = once(["connect", "--role", "reader"])
    cases["connect, writer over loopback"] = once(
        ["connect", "--role", "writer"],
        files=_tidb_files(
            TIDB_HOST="localhost", TIDB_SSL_VERIFY_CERT="false", TIDB_SSL_VERIFY_IDENTITY="false"
        ),
    )
    cases["connect, admin"] = once(["connect", "--role", "admin"])
    cases["connect, admin in GitHub Actions"] = once(
        ["connect", "--role", "admin"], environ={"GITHUB_ACTIONS": "true"}
    )
    cases["connect, access denied"] = once(
        ["connect", "--role", "reader"], failure=_DriverError(1045, SERVER_TEXT)
    )
    cases["connect, certificate refused"] = once(
        ["connect", "--role", "reader"],
        failure=ssl.SSLCertVerificationError("certificate verify failed"),
    )
    cases["connect, PyMySQL missing"] = once(["connect", "--role", "reader"], driver="missing")
    cases["connect, a query refused"] = once(
        ["connect", "--role", "reader"],
        answers=[("reader SHOW GRANTS", _DriverError(1227, SERVER_TEXT))],
    )
    cases["connect, settings missing"] = once(
        ["connect", "--role", "writer"], files=_tidb_files(TIDB_HOST=None)
    )
    for name, extra in (("in GitHub Actions", {"GITHUB_ACTIONS": "true"}),):
        for argv in (["identities"], ["identities", "--apply"]):
            cases[f"{' '.join(argv)}, {name}"] = once(argv, environ=extra)
    cases["identities, plan"] = once(
        ["identities"], files=_tidb_files(**{name: None for name in list(TIDB_SETTINGS)[4:]})
    )
    context = run(files=_tidb_files(**{name: None for name in list(TIDB_SETTINGS)[4:]}))
    cases["identities --apply, then again"] = [
        context.command(main, ["identities", "--apply"], env(context)),
        context.command(main, ["identities", "--apply"], env(context)),
    ]
    context = run(files=_tidb_files(TIDB_WRITER_PASSWORD=None))
    context.server.users[f"{PREFIX}.dpl_writer"] = [
        f"GRANT USAGE ON *.* TO '{PREFIX}.dpl_writer'@'%'"
    ]
    cases["identities --apply, an existing user without a password, then rotated"] = [
        context.command(main, ["identities", "--apply"], env(context)),
        context.command(main, ["identities", "--apply", "--rotate", "writer"], env(context)),
    ]
    context = run()
    context.server.users[f"{PREFIX}.dpl_reader"] = [
        f"GRANT SELECT,DELETE ON `{DATABASE}`.* TO '{PREFIX}.dpl_reader'@'%'"
    ]
    context.server.users[f"{PREFIX}.dpl_writer"] = [
        f"GRANT SELECT ON `{DATABASE}`.* TO '{PREFIX}.dpl_writer'@'%'"
    ]
    cases["identities --apply, extra and missing privileges"] = context.command(
        main, ["identities", "--apply"], env(context)
    )
    cases["identities, an administrator without a prefix"] = once(
        ["identities"], files=_tidb_files(TIDB_USER="root")
    )
    probe_answers: list[tuple[str, Any]] = [
        ("JSON_UNQUOTE(JSON_EXTRACT(", [("gdp", "7.5", 1, 0)]),
        ("VEC_COSINE_DISTANCE(", [("0.5", "1.25", 8)]),
    ]
    cases["capabilities"] = once(
        ["capabilities", "--output", "out/capabilities.json"], answers=probe_answers
    )
    cases["capabilities, a version that is not TiDB"] = once(
        ["capabilities"], answers=[("SELECT VERSION()", [("8.0.36",)]), *probe_answers]
    )
    context = run(answers=probe_answers)
    register({})
    try:
        cases["capabilities, provider not registered"] = context.command(
            main, ["capabilities"], env(context)
        )
    finally:
        register(providers(modules.model))
    context = run()
    cases["publish, preview"] = resolved(context, ["publish", *pins], (source, 4096))
    context = run()
    cases["publish, preview with the default cache"] = resolved(
        context, ["publish", *pins[:6]], (source, 4096)
    )
    context = run()
    refused = modules.tables.PublicationError("Expected a complete SHA-256.")
    cases["publish, a refused pin"] = resolved(context, ["publish", *pins, "--apply"], refused)
    context = run()
    missing = modules.errors.ConfigurationError(
        "Archive settings are missing.", missing=("DPL_CURATED_BUCKET",)
    )
    cases["publish, archive settings missing"] = resolved(context, ["publish", *pins], missing)
    context = run()
    with _resolver(modules, None):
        cases["publish, no resolver installed"] = context.command(
            main, ["publish", *pins], env(context)
        )
    context = run()
    with _resolver(modules, _Resolver(context.log, context.root, (source, 4096))):
        apply = ["publish", *pins, "--apply", "--batch-size", "2", "--receipt", "out/receipt.json"]
        cases["publish --apply, verify, publish again, tiflash --apply"] = [
            context.command(main, apply, env(context)),
            context.command(main, ["verify", *pins, "--output", "out/verify.json"], env(context)),
            context.command(main, apply[:-2], env(context)),
            context.command(
                main, ["tiflash", *pins, "--apply", "--wait-seconds", "0"], env(context)
            ),
            context.command(main, ["tiflash", *pins, "--output", "out/tiflash.json"], env(context)),
        ]
    context = run(answers=[("reader SELECT /*+ READ_FROM_STORAGE(TIFLASH[", [("AAA", 2, 4.0)])])
    with _resolver(modules, _Resolver(context.log, context.root, (source, 4096))):
        cases["tiflash, engines disagree"] = [
            context.command(main, ["publish", *pins, "--apply"], env(context)),
            context.command(
                main, ["tiflash", *pins, "--apply", "--wait-seconds", "0"], env(context)
            ),
        ]
    context = run()
    with _resolver(modules, _Resolver(context.log, context.root, (source, 4096))):
        cases["tiflash, replica unavailable"] = [
            context.command(main, ["publish", *pins, "--apply"], env(context)),
            context.command(main, ["tiflash", *pins, "--wait-seconds", "12"], env(context)),
        ]
    no_numbers = _source(
        modules,
        columns=(("geo", "VARCHAR"), ("year", "VARCHAR"), ("value", "VARCHAR")),
        rows=(("AAA", "2020", "x"),),
    )
    context = run()
    with _resolver(modules, _Resolver(context.log, context.root, (no_numbers, 1024))):
        cases["tiflash, nothing numeric"] = [
            context.command(main, ["publish", *pins, "--apply"], env(context)),
            context.command(
                main, ["tiflash", *pins, "--apply", "--wait-seconds", "0"], env(context)
            ),
        ]
    context = run()
    with _resolver(modules, _Resolver(context.log, context.root, (source, 4096))):
        cases["verify and tiflash, nothing accepted"] = [
            context.command(main, ["verify", *pins], env(context)),
            context.command(main, ["tiflash", *pins], env(context)),
        ]
    context = run()
    context.server.tables[LEDGER] = (
        [],
        [
            (
                "example-dataset.observations",
                PARQUET,
                CATALOG,
                "f" * 64,
                "observations__0123456789ab",
                5,
                CLOCK,
            )
        ],
    )
    cases["verify, different content"] = resolved(context, ["verify", *pins], (source, 4096))
    context = run(
        answers=[
            ("DATA_LENGTH + INDEX_LENGTH), 0) FROM information_schema.TABLES", [(5_200_000_000,)])
        ]
    )
    with _resolver(modules, _Resolver(context.log, context.root, (source, 4096))):
        cases["publish --apply, quota stops non-essential, then essential"] = [
            context.command(main, ["publish", *pins, "--apply"], env(context)),
            context.command(main, ["publish", *pins, "--apply", "--essential"], env(context)),
        ]
    context = run()
    large = 64 * 1024 * 1024 + 1
    cases["publish --apply, a large table"] = resolved(
        context, ["publish", *pins, "--apply", "--essential"], (source, large)
    )
    context = run(
        answers=[("writer CREATE TABLE `observations__", _DriverError(1105, SERVER_TEXT))]
    )
    cases["publish --apply, the table refused"] = resolved(
        context, ["publish", *pins, "--apply"], (source, 4096)
    )
    context = run()
    duplicates = _source(modules, rows=(("AAA", 2020, 1.0), ("AAA", 2020, 2.0)))
    cases["publish, duplicate keys"] = resolved(context, ["publish", *pins], (duplicates, 4096))
    cases["quota"] = once(["quota", "--output", "out/quota.json"])
    cases["quota, writer"] = once(["quota", "--role", "writer"])
    cases["quota, a figure refused"] = once(
        ["quota"],
        answers=[("FROM information_schema.PROCESSLIST", _DriverError(1227, SERVER_TEXT))],
    )
    cases["quota, cannot connect"] = once(["quota"], failure=_DriverError(2003, SERVER_TEXT))
    cases["quota, admin role"] = once(["quota", "--role", "admin"])
    context = run()
    register({})
    try:
        cases["quota, provider not registered"] = context.command(main, ["quota"], env(context))
    finally:
        register(providers(modules.model))
    return cases


CLI_SCENARIOS: dict[str, Callable[[Any, Path, Callable[[Any], None]], dict[str, Any]]] = {
    "support": cli_support,
    "config": config_cli,
    "tidb": tidb_cli,
}


# Frozen from the lab: CLI_SCENARIOS at SOURCE_COMMIT.
CLI_FROZEN: dict[str, dict[str, Any]] = {
    "support": {
        "constants": {
            "EXIT_CONFIGURATION": 2,
            "EXIT_DATABASE": 3,
            "EXIT_REJECTED": 4,
            "LARGE_BYTES": 67108864,
            "LARGE_ROWS": 1000000,
            "DEFAULT_CACHE": "~/.cache/data-platform-lab/research",
            "Rejected": [
                "Rejected",
                "RuntimeError",
                "Exception",
                "BaseException",
                "object",
            ],
        },
        "emit": {
            "stdout": {
                "stdout": (
                    '{\n  "a": {\n    "c": "1.50",\n    "d": "2026-01-02",\n    '
                    '"z": "cache/x.parquet"\n  },\n  "b": [\n    null,\n    true,\n    '
                    '1.5,\n    "\\u00e9"\n  ],\n  "nested": {\n    "empty": {},\n    '
                    '"list": []\n  },\n  "status": "valid"\n}\n'
                ),
                "file": None,
            },
            "and a file": {
                "stdout": (
                    '{\n  "a": {\n    "c": "1.50",\n    "d": "2026-01-02",\n    '
                    '"z": "cache/x.parquet"\n  },\n  "b": [\n    null,\n    true,\n    '
                    '1.5,\n    "\\u00e9"\n  ],\n  "nested": {\n    "empty": {},\n    '
                    '"list": []\n  },\n  "status": "valid"\n}\n'
                ),
                "file": (
                    '{\n  "a": {\n    "c": "1.50",\n    "d": "2026-01-02",\n    '
                    '"z": "cache/x.parquet"\n  },\n  "b": [\n    null,\n    true,\n    '
                    '1.5,\n    "\\u00e9"\n  ],\n  "nested": {\n    "empty": {},\n    '
                    '"list": []\n  },\n  "status": "valid"\n}\n'
                ),
            },
        },
        "in_github_actions": {
            "{'GITHUB_ACTIONS': 'true'}": True,
            "{'GITHUB_ACTIONS': 'True'}": False,
            "{'GITHUB_ACTIONS': '1'}": False,
            "{'GITHUB_ACTIONS': ''}": False,
            "{'CI': 'true'}": False,
            "{}": False,
        },
        "add_pin_arguments": {
            "help": [
                (
                    "usage: example pins [-h] --dataset DATASET --catalog CATALOG --parquet "
                    "PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --dataset DATASET     e.g. gdp-resilience.wdi_observations",
                "  --catalog CATALOG     Catalogue SHA-256 (exact pin).",
                "  --parquet PARQUET     Parquet SHA-256 (exact pin).",
                "  --backend {r2,cache}",
                "  --cache-root CACHE_ROOT",
            ],
            "defaults": {
                "backend": "cache",
                "cache_root": "~/.cache/data-platform-lab/research",
                "catalog": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "dataset": "example-dataset.observations",
                "parquet": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "r2 and a cache root": {
                "backend": "r2",
                "cache_root": "cache/research",
                "catalog": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "dataset": "example-dataset.observations",
                "parquet": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            },
            "missing parquet pin": {
                "exit": 2,
                "stdout": [],
                "stderr": [
                    (
                        "usage: example pins [-h] --dataset DATASET --catalog CATALOG "
                        "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT]"
                    ),
                    "example pins: error: the following arguments are required: --parquet",
                ],
            },
            "unknown backend": {
                "exit": 2,
                "stdout": [],
                "stderr": [
                    (
                        "usage: example pins [-h] --dataset DATASET --catalog CATALOG "
                        "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT]"
                    ),
                    (
                        "example pins: error: argument --backend: invalid choice: 's3' (choose "
                        "from r2, cache)"
                    ),
                ],
            },
            "abbreviation": {
                "exit": 2,
                "stdout": [],
                "stderr": [
                    (
                        "usage: example pins [-h] --dataset DATASET --catalog CATALOG "
                        "--parquet PARQUET [--backend {r2,cache}] [--cache-root CACHE_ROOT]"
                    ),
                    "example pins: error: the following arguments are required: --dataset",
                ],
            },
        },
        "is_large": {
            "0 bytes, 0 rows": False,
            "67108864 bytes, 0 rows": False,
            "67108865 bytes, 0 rows": True,
            "0 bytes, 1000000 rows": False,
            "0 bytes, 1000001 rows": True,
        },
        "pinned_source": [
            (
                "without a resolver: raised RuntimeError: No source resolver is installed; the "
                "data-platform-lab entry point installs one."
            ),
            "installed, replacing None",
            (
                "resolver('example-dataset.observations', "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "backend='r2', cache_root=cache, environ=['A'], root=<root>)"
            ),
            "returned 'example-dataset.observations', 4096",
            "replaced the first: True",
            (
                "resolver('example-dataset.observations', "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "backend='r2', cache_root=cache, environ=None, root=None)"
            ),
            "refused: raised PublicationError: Expected a complete SHA-256.",
            "removed the second: True",
        ],
    },
    "config": {
        "help": {
            "argv": [
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "usage: data-platform-lab config [-h] {files,check,roles,providers,quota} ...",
                "",
                "positional arguments:",
                "  {files,check,roles,providers,quota}",
                "    files               Show which environment files define which names.",
                "    check               Validate the settings one operation needs.",
                "    roles               List object-storage roles and their setting names.",
                "    providers           List providers and capability evidence.",
                "    quota               Compare documented quotas with measurements.",
                "",
                "options:",
                "  -h, --help            show this help message and exit",
            ],
        },
        "no operation": {
            "argv": [],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "usage: data-platform-lab config [-h] {files,check,roles,providers,quota} ...",
                "data-platform-lab config: error: the following arguments are required: operation",
            ],
        },
        "roles": {
            "argv": [
                "roles",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "roles": [',
                "    {",
                '      "cloudflare_token": "Object Read only, scoped to the bucket",',
                '      "credential_order": [',
                "        [",
                '          "DPL_MIRROR_ACCESS_KEY_ID",',
                '          "DPL_MIRROR_SECRET_ACCESS_KEY"',
                "        ]",
                "      ],",
                '      "endpoint_alternative": "R2_ACCOUNT_ID",',
                '      "key_prefix": "",',
                '      "legacy_locations": [],',
                (
                    '      "purpose": "Read pinned raw objects from the registry\'s private '
                    'R2 mirror.",'
                ),
                '      "required": [',
                '        "DPL_MIRROR_BUCKET",',
                '        "DPL_MIRROR_ENDPOINT",',
                '        "DPL_MIRROR_ACCESS_KEY_ID",',
                '        "DPL_MIRROR_SECRET_ACCESS_KEY"',
                "      ],",
                '      "role": "raw-mirror-read",',
                '      "writes": false',
                "    },",
                "    {",
                '      "cloudflare_token": "Object Read only, scoped to the bucket",',
                '      "credential_order": [',
                "        [",
                '          "DPL_CURATED_READ_ACCESS_KEY_ID",',
                '          "DPL_CURATED_READ_SECRET_ACCESS_KEY"',
                "        ],",
                "        [",
                '          "DPL_CURATED_ACCESS_KEY_ID",',
                '          "DPL_CURATED_SECRET_ACCESS_KEY"',
                "        ]",
                "      ],",
                '      "endpoint_alternative": "R2_ACCOUNT_ID",',
                '      "key_prefix": "research/curated",',
                '      "legacy_locations": [',
                '        "DPL_S3_BUCKET",',
                '        "DPL_S3_ENDPOINT_URL"',
                "      ],",
                (
                    '      "purpose": "Resolve published Silver/Gold Parquet from the '
                    'curated research archive.",'
                ),
                '      "required": [',
                '        "DPL_CURATED_BUCKET",',
                '        "DPL_CURATED_ENDPOINT",',
                '        "DPL_CURATED_READ_ACCESS_KEY_ID",',
                '        "DPL_CURATED_READ_SECRET_ACCESS_KEY"',
                "      ],",
                '      "role": "curated-read",',
                '      "writes": false',
                "    },",
                "    {",
                '      "cloudflare_token": "Object Read & Write, scoped to the bucket",',
                '      "credential_order": [',
                "        [",
                '          "DPL_CURATED_ACCESS_KEY_ID",',
                '          "DPL_CURATED_SECRET_ACCESS_KEY"',
                "        ]",
                "      ],",
                '      "endpoint_alternative": "R2_ACCOUNT_ID",',
                '      "key_prefix": "research/curated",',
                '      "legacy_locations": [',
                '        "DPL_S3_BUCKET",',
                '        "DPL_S3_ENDPOINT_URL"',
                "      ],",
                (
                    '      "purpose": "Publish accepted Silver/Gold Parquet and catalogues '
                    'to the curated archive.",'
                ),
                '      "required": [',
                '        "DPL_CURATED_BUCKET",',
                '        "DPL_CURATED_ENDPOINT",',
                '        "DPL_CURATED_ACCESS_KEY_ID",',
                '        "DPL_CURATED_SECRET_ACCESS_KEY"',
                "      ],",
                '      "role": "curated-publish",',
                '      "writes": true',
                "    }",
                "  ]",
                "}",
            ],
        },
        "files": {
            "argv": [
                "files",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "files": {',
                '    ".env": [',
                '      "SHARED_SETTING"',
                "    ],",
                '    ".env.local": [',
                '      "LOCAL_ONLY"',
                "    ]",
                "  },",
                '  "root": "<root>"',
                "}",
            ],
        },
        "files for providers": {
            "argv": [
                "files",
                "--provider",
                "r2",
                "--provider",
                "tidb",
                "--provider",
                "neon",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "files": {',
                '    ".env": [',
                '      "SHARED_SETTING"',
                "    ],",
                '    ".env.local": [',
                '      "LOCAL_ONLY"',
                "    ],",
                '    ".env.r2": [',
                '      "DPL_CURATED_ACCESS_KEY_ID",',
                '      "DPL_CURATED_BUCKET",',
                '      "DPL_CURATED_SECRET_ACCESS_KEY",',
                '      "PRESENT",',
                '      "R2_ACCOUNT_ID"',
                "    ],",
                '    ".env.tidb": [',
                '      "TIDB_DATABASE",',
                '      "TIDB_HOST"',
                "    ]",
                "  },",
                '  "root": "<root>"',
                "}",
            ],
        },
        "files, DPL_ENV_DIR is not a directory": {
            "argv": [
                "files",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "DPL_ENV_DIR does not name a directory.", "invalid": '
                    '["DPL_ENV_DIR"], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "check, a role": {
            "argv": [
                "check",
                "--role",
                "curated-publish",
                "--no-legacy",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "bucket": "example-curated",',
                '  "credential_names": [',
                '    "DPL_CURATED_ACCESS_KEY_ID",',
                '    "DPL_CURATED_SECRET_ACCESS_KEY"',
                "  ],",
                '  "endpoint": "https://***.r2.cloudflarestorage.com",',
                '  "key_prefix": "research/curated",',
                '  "least_privilege": true,',
                '  "legacy_settings": [],',
                '  "provider": "cloudflare-r2",',
                '  "role": "curated-publish",',
                '  "sources": {',
                '    "bucket": "DPL_CURATED_BUCKET (.env.r2)",',
                '    "credentials": "DPL_CURATED_ACCESS_KEY_ID (.env.r2)",',
                '    "endpoint": "derived from R2_ACCOUNT_ID (.env.r2)"',
                "  },",
                '  "status": "valid",',
                '  "writes": true',
                "}",
            ],
        },
        "check, a role with a bucket and endpoint": {
            "argv": [
                "check",
                "--role",
                "curated-read",
                "--bucket",
                "example-other",
                "--endpoint",
                "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "bucket": "example-other",',
                '  "credential_names": [',
                '    "DPL_CURATED_ACCESS_KEY_ID",',
                '    "DPL_CURATED_SECRET_ACCESS_KEY"',
                "  ],",
                '  "endpoint": "https://***.r2.cloudflarestorage.com",',
                '  "key_prefix": "research/curated",',
                '  "least_privilege": false,',
                '  "legacy_settings": [],',
                '  "provider": "cloudflare-r2",',
                '  "role": "curated-read",',
                '  "sources": {',
                '    "bucket": "command-line argument",',
                '    "credentials": "DPL_CURATED_ACCESS_KEY_ID (.env.r2)",',
                '    "endpoint": "command-line argument"',
                "  },",
                '  "status": "valid",',
                '  "writes": false',
                "}",
            ],
        },
        "check, least privilege refused": {
            "argv": [
                "check",
                "--role",
                "curated-read",
                "--require-least-privilege",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Role curated-read would use broader credentials than it '
                    'needs.", "invalid": ["DPL_CURATED_ACCESS_KEY_ID", '
                    '"DPL_CURATED_SECRET_ACCESS_KEY"], "missing": [], "status": '
                    '"invalid"}'
                ),
            ],
        },
        "check, an invalid bucket": {
            "argv": [
                "check",
                "--role",
                "curated-read",
                "--bucket",
                "Example_Bucket",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Object storage role curated-read is not usable.", '
                    '"invalid": ["--bucket"], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "check, missing settings": {
            "argv": [
                "check",
                "--role",
                "raw-mirror-read",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Object storage role raw-mirror-read is not usable.", '
                    '"invalid": [], "missing": ["DPL_MIRROR_BUCKET", '
                    '"DPL_MIRROR_ENDPOINT", "DPL_MIRROR_ACCESS_KEY_ID", '
                    '"DPL_MIRROR_SECRET_ACCESS_KEY"], "status": "invalid"}'
                ),
            ],
        },
        "check, names": {
            "argv": [
                "check",
                "--names",
                "PRESENT",
                "SHARED_SETTING",
                "--provider",
                "r2",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "sources": {',
                '    "PRESENT": ".env.r2",',
                '    "SHARED_SETTING": ".env"',
                "  },",
                '  "status": "valid"',
                "}",
            ],
        },
        "check, names missing": {
            "argv": [
                "check",
                "--names",
                "PRESENT",
                "ABSENT",
                "EMPTY_SETTING",
                "--provider",
                "r2",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Required settings are missing.", "invalid": [], '
                    '"missing": ["ABSENT", "EMPTY_SETTING"], "status": "invalid"}'
                ),
            ],
        },
        "check, a role and names": {
            "argv": [
                "check",
                "--role",
                "curated-read",
                "--names",
                "PRESENT",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab config check [-h] (--role "
                    "{raw-mirror-read,curated-read,curated-publish} | --names NAME [NAME ...]) "
                    "[--provider PROVIDER] [--bucket BUCKET] [--endpoint ENDPOINT] "
                    "[--no-legacy] [--require-least-privilege]"
                ),
                (
                    "data-platform-lab config check: error: argument --names: not allowed with "
                    "argument --role"
                ),
            ],
        },
        "check, an unknown role": {
            "argv": [
                "check",
                "--role",
                "curated-write",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab config check [-h] (--role "
                    "{raw-mirror-read,curated-read,curated-publish} | --names NAME [NAME ...]) "
                    "[--provider PROVIDER] [--bucket BUCKET] [--endpoint ENDPOINT] "
                    "[--no-legacy] [--require-least-privilege]"
                ),
                (
                    "data-platform-lab config check: error: argument --role: invalid choice: "
                    "'curated-write' (choose from raw-mirror-read, curated-read, "
                    "curated-publish)"
                ),
            ],
        },
        "providers": {
            "argv": [
                "providers",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "providers": [',
                "    {",
                '      "auth": "TLS with a user and password per role",',
                '      "capabilities": {',
                '        "change-streams": "unknown",',
                '        "columnar-analytics": "documented",',
                '        "distributed-transactions": "unknown",',
                '        "document-store": "unsupported",',
                '        "ducklake-tables": "unknown",',
                '        "event-broker": "unknown",',
                '        "full-text-search": "documented",',
                '        "hybrid-execution": "unknown",',
                '        "iceberg-tables": "unknown",',
                '        "json-documents": "verified",',
                '        "object-storage": "unknown",',
                '        "relational-sql": "verified",',
                '        "transactions": "verified",',
                '        "vector-index": "verified",',
                '        "vector-similarity": "verified",',
                '        "vector-storage": "unknown"',
                "      },",
                '      "category": "relational",',
                '      "credential_references": [',
                '        "TIDB_WRITER_USER",',
                '        "TIDB_WRITER_PASSWORD",',
                '        "TIDB_READER_USER",',
                '        "TIDB_READER_PASSWORD"',
                "      ],",
                '      "docs": "https://example.org/docs/tidb.html",',
                '      "engine": "tidb",',
                '      "env_file": ".env.tidb",',
                '      "plan": "Starter with an example spending limit",',
                '      "provider": "tidb-starter",',
                '      "quotas": [',
                "        {",
                '          "limit": 5368709120,',
                '          "metric": "row-storage",',
                '          "note": "Free allowance for each of the first five instances.",',
                '          "period": "instant",',
                '          "scope": "instance",',
                '          "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '          "unit": "bytes"',
                "        },",
                "        {",
                '          "limit": 5368709120,',
                '          "metric": "columnar-storage",',
                (
                    '          "note": "TiFlash replicas; Starter keeps two replicas of '
                    'each table.",'
                ),
                '          "period": "instant",',
                '          "scope": "instance",',
                '          "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '          "unit": "bytes"',
                "        },",
                "        {",
                '          "limit": 50000000,',
                '          "metric": "request-units",',
                '          "note": "New connections are refused when exhausted at $0.",',
                '          "period": "month",',
                '          "scope": "instance",',
                '          "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '          "unit": "request-units"',
                "        },",
                "        {",
                '          "limit": 400,',
                '          "metric": "connections",',
                '          "period": "instant",',
                '          "scope": "instance",',
                (
                    '          "source": '
                    '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                ),
                '          "unit": "connections"',
                "        }",
                "      ],",
                (
                    '      "service": "TiDB Cloud Starter (MySQL-compatible, distributed) '
                    'example-cluster",'
                ),
                '      "spending_guard": "An example guard: the spending limit stays at $0.",',
                '      "status": "operational",',
                '      "supplier": "PingCAP"',
                "    },",
                "    {",
                '      "auth": "access keys per role",',
                '      "capabilities": {',
                '        "change-streams": "unknown",',
                '        "columnar-analytics": "unknown",',
                '        "distributed-transactions": "unknown",',
                '        "document-store": "unknown",',
                '        "ducklake-tables": "unknown",',
                '        "event-broker": "unknown",',
                '        "full-text-search": "unknown",',
                '        "hybrid-execution": "unknown",',
                '        "iceberg-tables": "unknown",',
                '        "json-documents": "unknown",',
                '        "object-storage": "verified",',
                '        "relational-sql": "unsupported",',
                '        "transactions": "unknown",',
                '        "vector-index": "documented",',
                '        "vector-similarity": "unknown",',
                '        "vector-storage": "unknown"',
                "      },",
                '      "category": "object-storage",',
                '      "credential_references": [',
                '        "DPL_CURATED_ACCESS_KEY_ID",',
                '        "DPL_CURATED_SECRET_ACCESS_KEY"',
                "      ],",
                '      "docs": "https://example.org/docs/storage.html",',
                '      "engine": "s3",',
                '      "env_file": ".env.r2",',
                '      "plan": "Free",',
                '      "provider": "example-store",',
                '      "quotas": [',
                "        {",
                '          "limit": 10000000000,',
                '          "metric": "storage",',
                '          "note": "Average stored bytes over the month.",',
                '          "period": "month",',
                '          "scope": "account",',
                '          "source": "https://example.org/pricing",',
                '          "unit": "bytes"',
                "        },",
                "        {",
                '          "limit": 1000000,',
                '          "metric": "class-a-operations",',
                '          "period": "month",',
                '          "scope": "account",',
                '          "source": "https://example.org/pricing",',
                '          "unit": "operations"',
                "        }",
                "      ],",
                '      "service": "Example Object Storage example-bucket",',
                '      "spending_guard": "",',
                '      "status": "operational",',
                '      "supplier": "Example Supplier"',
                "    },",
                "    {",
                '      "auth": "",',
                '      "capabilities": {',
                '        "change-streams": "unknown",',
                '        "columnar-analytics": "unknown",',
                '        "distributed-transactions": "unknown",',
                '        "document-store": "unknown",',
                '        "ducklake-tables": "unknown",',
                '        "event-broker": "unknown",',
                '        "full-text-search": "unknown",',
                '        "hybrid-execution": "unknown",',
                '        "iceberg-tables": "unknown",',
                '        "json-documents": "unknown",',
                '        "object-storage": "unknown",',
                '        "relational-sql": "unknown",',
                '        "transactions": "unknown",',
                '        "vector-index": "documented",',
                '        "vector-similarity": "unknown",',
                '        "vector-storage": "unknown"',
                "      },",
                '      "category": "search",',
                '      "credential_references": [],',
                '      "docs": "https://example.org/docs/search.html",',
                '      "engine": "example",',
                '      "env_file": null,',
                '      "plan": "Free",',
                '      "provider": "example-inactive",',
                '      "quotas": [],',
                '      "service": "Example Search",',
                '      "spending_guard": "",',
                '      "status": "inactive",',
                '      "supplier": "Example Supplier"',
                "    }",
                "  ]",
                "}",
            ],
        },
        "providers offering vector-index": {
            "argv": [
                "providers",
                "--capability",
                "vector-index",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "capability": "vector-index",',
                '  "providers": [',
                "    {",
                '      "evidence": "verified",',
                '      "provider": "tidb-starter"',
                "    },",
                "    {",
                '      "evidence": "documented",',
                '      "provider": "example-store"',
                "    }",
                "  ]",
                "}",
            ],
        },
        "providers offering object-storage": {
            "argv": [
                "providers",
                "--capability",
                "object-storage",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "capability": "object-storage",',
                '  "providers": [',
                "    {",
                '      "evidence": "verified",',
                '      "provider": "example-store"',
                "    }",
                "  ]",
                "}",
            ],
        },
        "providers offering relational-sql": {
            "argv": [
                "providers",
                "--capability",
                "relational-sql",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "capability": "relational-sql",',
                '  "providers": [',
                "    {",
                '      "evidence": "verified",',
                '      "provider": "tidb-starter"',
                "    }",
                "  ]",
                "}",
            ],
        },
        "providers offering document-store": {
            "argv": [
                "providers",
                "--capability",
                "document-store",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "capability": "document-store",',
                '  "providers": []',
                "}",
            ],
        },
        "quota, nothing measured": {
            "argv": [
                "quota",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "row-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "columnar-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000000,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "request-units",',
                '      "period": "month",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "request-units",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 400,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/serverless-limitations/",',
                '      "unit": "connections",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "storage",',
                '      "period": "month",',
                '      "provider": "example-store",',
                '      "ratio": null,',
                '      "source": "https://example.org/pricing",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 1000000,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "class-a-operations",',
                '      "period": "month",',
                '      "provider": "example-store",',
                '      "ratio": null,',
                '      "source": "https://example.org/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    }",
                "  ]",
                "}",
            ],
        },
        "quota, measurements: valid": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": null,',
                '      "method": "information_schema",',
                '      "metric": "row-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.000373,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": 2000000.0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "columnar-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000000,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "request-units",',
                '      "period": "month",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "request-units",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 400,',
                '      "measured_at": null,',
                '      "method": "not measured",',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/serverless-limitations/",',
                '      "unit": "connections",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "restrict-large",',
                '      "basis": "measured",',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-06T00:00:00Z",',
                '      "method": "bucket metrics",',
                '      "metric": "storage",',
                '      "period": "month",',
                '      "provider": "example-store",',
                '      "ratio": 0.86,',
                '      "source": "https://example.org/pricing",',
                '      "unit": "bytes",',
                '      "used": 8600000000.0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 1000000,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "class-a-operations",',
                '      "period": "month",',
                '      "provider": "example-store",',
                '      "ratio": null,',
                '      "source": "https://example.org/pricing",',
                '      "unit": "operations",',
                '      "used": null',
                "    }",
                "  ]",
                "}",
            ],
        },
        "quota, measurements: unknown provider": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "\"Unknown provider 'nowhere' in measurements.\"",
            ],
        },
        "quota, measurements: unknown metric": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "\"example-store has no quota named 'egress'.\"",
            ],
        },
        "quota, measurements: wrong unit": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "example-store storage must be measured in bytes.",
            ],
        },
        "quota, measurements: negative": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "example-store storage cannot be negative.",
            ],
        },
        "quota, measurements: duplicate": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "Duplicate measurement for example-store storage.",
            ],
        },
        "quota, measurements: not a list": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Measurements must be a JSON list.", "invalid": [], '
                    '"missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota, measurements: not an object": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Each measurement must be a JSON object.", "invalid": [], '
                    '"missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota, measurements: boolean value": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "A measurement value must be a number or null.", '
                    '"invalid": [], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota, measurements: text value": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "A measurement value must be a number or null.", '
                    '"invalid": [], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota, measurements: missing method": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Each measurement needs provider, metric, unit and '
                    'method.", "invalid": [], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota, measurements: empty unit": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Each measurement needs provider, metric, unit and '
                    'method.", "invalid": [], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota, measurements: unknown basis": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "A measurement basis must be measured, lower-bound or '
                    'estimated.", "invalid": [], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota for one provider": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
                "--provider",
                "tidb-starter",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": null,',
                '      "method": "information_schema",',
                '      "metric": "row-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.000373,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": 2000000.0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "columnar-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000000,',
                '      "measured_at": null,',
                '      "method": null,',
                '      "metric": "request-units",',
                '      "period": "month",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "request-units",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 400,',
                '      "measured_at": null,',
                '      "method": "not measured",',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/serverless-limitations/",',
                '      "unit": "connections",',
                '      "used": null',
                "    }",
                "  ]",
                "}",
            ],
        },
        "quota, an unreadable file": {
            "argv": [
                "quota",
                "--measurements",
                "missing.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Cannot read measurements from missing.json.", "invalid": '
                    '[], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota, invalid JSON": {
            "argv": [
                "quota",
                "--measurements",
                "<root>/usage.json",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Cannot read measurements from usage.json.", "invalid": '
                    '[], "missing": [], "status": "invalid"}'
                ),
            ],
        },
        "quota, an unregistered provider": {
            "argv": [
                "quota",
                "--provider",
                "example-other",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab config quota [-h] [--measurements MEASUREMENTS] "
                    "[--provider {example-inactive,example-store,tidb-starter}]"
                ),
                (
                    "data-platform-lab config quota: error: argument --provider: invalid "
                    "choice: 'example-other' (choose from example-inactive, example-store, "
                    "tidb-starter)"
                ),
            ],
        },
        "providers, nothing registered": {
            "argv": [
                "providers",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "providers": []',
                "}",
            ],
        },
        "quota, nothing registered": {
            "argv": [
                "quota",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": []',
                "}",
            ],
        },
    },
    "tidb": {
        "help": {
            "argv": [
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab tidb [-h] "
                    "{check,connect,identities,capabilities,publish,verify,tiflash,quota} ..."
                ),
                "",
                "positional arguments:",
                "  {check,connect,identities,capabilities,publish,verify,tiflash,quota}",
                "    check               Validate settings for one role; no connection.",
                "    connect             Connect over TLS and report value-free facts.",
                "    identities          Create the database, writer and reader.",
                "    capabilities        Documented versus verified capabilities.",
                "    publish             Preview or publish one pinned Parquet table.",
                "    verify              Re-verify an accepted table as the reader.",
                "    tiflash             TiFlash pilot on an accepted table.",
                "    quota               Measure what SQL exposes and assess it.",
                "",
                "options:",
                "  -h, --help            show this help message and exit",
            ],
        },
        "publish help": {
            "argv": [
                "publish",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab tidb publish [-h] --dataset DATASET --catalog "
                    "CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--batch-size BATCH_SIZE] [--receipt "
                    "RECEIPT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --dataset DATASET     e.g. gdp-resilience.wdi_observations",
                "  --catalog CATALOG     Catalogue SHA-256 (exact pin).",
                "  --parquet PARQUET     Parquet SHA-256 (exact pin).",
                "  --backend {r2,cache}",
                "  --cache-root CACHE_ROOT",
                "  --apply",
                "  --essential",
                "  --batch-size BATCH_SIZE",
                "  --receipt RECEIPT",
            ],
        },
        "no command": {
            "argv": [],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab tidb [-h] "
                    "{check,connect,identities,capabilities,publish,verify,tiflash,quota} ..."
                ),
                "data-platform-lab tidb: error: the following arguments are required: command",
            ],
        },
        "check, writer": {
            "argv": [
                "check",
                "--role",
                "writer",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "host": "tidb-cloud",',
                '  "port": 4000,',
                '  "provider": "tidb-starter",',
                '  "region": "aws:example-region-1",',
                '  "role": "writer",',
                '  "sources": {',
                '    "TIDB_DATABASE": ".env.tidb",',
                '    "TIDB_HOST": ".env.tidb",',
                '    "TIDB_WRITER_USER": ".env.tidb"',
                "  },",
                '  "status": "valid",',
                '  "tls": {',
                '    "ca": "system trust store",',
                '    "enabled": true,',
                '    "verify_cert": true,',
                '    "verify_identity": true',
                "  },",
                '  "user": "***.dpl_writer"',
                "}",
            ],
        },
        "check, admin": {
            "argv": [
                "check",
                "--role",
                "admin",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "host": "tidb-cloud",',
                '  "port": 4000,',
                '  "provider": "tidb-starter",',
                '  "region": "aws:example-region-1",',
                '  "role": "admin",',
                '  "sources": {',
                '    "TIDB_DATABASE": ".env.tidb",',
                '    "TIDB_HOST": ".env.tidb",',
                '    "TIDB_USER": ".env.tidb"',
                "  },",
                '  "status": "valid",',
                '  "tls": {',
                '    "ca": "system trust store",',
                '    "enabled": true,',
                '    "verify_cert": true,',
                '    "verify_identity": true',
                "  },",
                '  "user": "***.root"',
                "}",
            ],
        },
        "check, reader missing": {
            "argv": [
                "check",
                "--role",
                "reader",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "TiDB settings for the reader role are incomplete or '
                    'invalid.", "invalid": [], "missing": ["TIDB_READER_USER", '
                    '"TIDB_READER_PASSWORD"], "status": "failed"}'
                ),
            ],
        },
        "check, invalid host and user": {
            "argv": [
                "check",
                "--role",
                "writer",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "TiDB settings for the writer role are incomplete or '
                    'invalid.", "invalid": ["TIDB_HOST", "TIDB_WRITER_USER"], '
                    '"missing": [], "status": "failed"}'
                ),
            ],
        },
        "check, loopback without TLS": {
            "argv": [
                "check",
                "--role",
                "reader",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "host": "loopback",',
                '  "port": 4001,',
                '  "provider": "tidb-starter",',
                '  "region": null,',
                '  "role": "reader",',
                '  "sources": {',
                '    "TIDB_DATABASE": ".env.tidb",',
                '    "TIDB_HOST": ".env.tidb",',
                '    "TIDB_PORT": ".env.tidb",',
                '    "TIDB_READER_USER": ".env.tidb",',
                '    "TIDB_SSL_VERIFY_CERT": ".env.tidb",',
                '    "TIDB_SSL_VERIFY_IDENTITY": ".env.tidb"',
                "  },",
                '  "status": "valid",',
                '  "tls": {',
                '    "ca": "system trust store",',
                '    "enabled": false,',
                '    "verify_cert": false,',
                '    "verify_identity": false',
                "  },",
                '  "user": "***.dpl_reader"',
                "}",
            ],
        },
        "check, an unknown role": {
            "argv": [
                "check",
                "--role",
                "owner",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                "usage: data-platform-lab tidb check [-h] --role {admin,writer,reader}",
                (
                    "data-platform-lab tidb check: error: argument --role: invalid choice: "
                    "'owner' (choose from admin, writer, reader)"
                ),
            ],
        },
        "connect, reader": {
            "argv": [
                "connect",
                "--role",
                "reader",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "reader.execute('SELECT 1', None)",
                (
                    "reader.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                    "'Ssl_cipher')\", None)"
                ),
                "reader.execute('SHOW GRANTS', None)",
                "reader.execute('SELECT VERSION()', None)",
                "reader.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "privileges": [',
                '    "SELECT"',
                "  ],",
                '  "role": "reader",',
                '  "round_trip_ms": 1.5,',
                '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                '  "status": "connected",',
                '  "tls_cipher": true,',
                '  "tls_version": "TLSv1.3"',
                "}",
            ],
        },
        "connect, writer over loopback": {
            "argv": [
                "connect",
                "--role",
                "writer",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='localhost', port=4000, "
                    "user='examplepfx.dpl_writer', password='<TIDB_WRITER_PASSWORD>', "
                    "database='example_db', ssl=None, connect_timeout=10, read_timeout=120, "
                    "write_timeout=120, autocommit=False, charset='utf8mb4', init_command='SET "
                    "SESSION max_execution_time = 60000, innodb_lock_wait_timeout = 20', "
                    "program_name='data-platform-lab')"
                ),
                "writer.execute('SELECT 1', None)",
                (
                    "writer.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                    "'Ssl_cipher')\", None)"
                ),
                "writer.execute('SHOW GRANTS', None)",
                "writer.execute('SELECT VERSION()', None)",
                "writer.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "privileges": [',
                '    "ALTER",',
                '    "CREATE",',
                '    "INDEX",',
                '    "INSERT",',
                '    "SELECT"',
                "  ],",
                '  "role": "writer",',
                '  "round_trip_ms": 1.5,',
                '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                '  "status": "connected",',
                '  "tls_cipher": true,',
                '  "tls_version": "TLSv1.3"',
                "}",
            ],
        },
        "connect, admin": {
            "argv": [
                "connect",
                "--role",
                "admin",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.root', password='<TIDB_PASSWORD>', "
                    "database=None, ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                    "minimum_version=TLSv1_2, check_hostname=True, verify_mode=CERT_REQUIRED), "
                    "connect_timeout=10, read_timeout=120, write_timeout=120, "
                    "autocommit=False, charset='utf8mb4', init_command='SET SESSION "
                    "max_execution_time = 60000, innodb_lock_wait_timeout = 20', "
                    "program_name='data-platform-lab')"
                ),
                "admin.execute('SELECT 1', None)",
                (
                    "admin.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                    "'Ssl_cipher')\", None)"
                ),
                "admin.execute('SHOW GRANTS', None)",
                "admin.execute('SELECT VERSION()', None)",
                "admin.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "privileges": [',
                '    "ALL PRIVILEGES"',
                "  ],",
                '  "role": "admin",',
                '  "round_trip_ms": 1.5,',
                '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                '  "status": "connected",',
                '  "tls_cipher": true,',
                '  "tls_version": "TLSv1.3"',
                "}",
            ],
        },
        "connect, admin in GitHub Actions": {
            "argv": [
                "connect",
                "--role",
                "admin",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The administrator identity is never used in GitHub '
                    'Actions.", "status": "failed"}'
                ),
            ],
        },
        "connect, access denied": {
            "argv": [
                "connect",
                "--role",
                "reader",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 1045, "error": "connect failed: access denied (check the '
                    'user name and password) (MySQL error 1045).", "status": "failed"}'
                ),
            ],
        },
        "connect, certificate refused": {
            "argv": [
                "connect",
                "--role",
                "reader",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": null, "error": "connect failed: TLS negotiation or '
                    'certificate verification failed.", "status": "failed"}'
                ),
            ],
        },
        "connect, PyMySQL missing": {
            "argv": [
                "connect",
                "--role",
                "reader",
            ],
            "calls": [
                "import_module('pymysql')",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": null, "error": "connect failed: PyMySQL is not installed '
                    '(poetry install --extras tidb).", "status": "failed"}'
                ),
            ],
        },
        "connect, a query refused": {
            "argv": [
                "connect",
                "--role",
                "reader",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "reader.execute('SELECT 1', None)",
                (
                    "reader.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                    "'Ssl_cipher')\", None)"
                ),
                "reader.execute('SHOW GRANTS', None)",
                "reader.rollback()",
                "reader.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 1227, "error": "query failed: a privilege the identity '
                    'lacks is required (MySQL error 1227).", "status": "failed"}'
                ),
            ],
        },
        "connect, settings missing": {
            "argv": [
                "connect",
                "--role",
                "writer",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "TiDB settings for the writer role are incomplete or '
                    'invalid.", "invalid": [], "missing": ["TIDB_HOST"], "status": '
                    '"failed"}'
                ),
            ],
        },
        "identities, in GitHub Actions": {
            "argv": [
                "identities",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Identities are provisioned locally, from the repository '
                    'root.", "status": "failed"}'
                ),
            ],
        },
        "identities --apply, in GitHub Actions": {
            "argv": [
                "identities",
                "--apply",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Identities are provisioned locally, from the repository '
                    'root.", "status": "failed"}'
                ),
            ],
        },
        "identities, plan": {
            "argv": [
                "identities",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.root', password='<TIDB_PASSWORD>', "
                    "database=None, ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                    "minimum_version=TLSv1_2, check_hostname=True, verify_mode=CERT_REQUIRED), "
                    "connect_timeout=10, read_timeout=120, write_timeout=120, "
                    "autocommit=False, charset='utf8mb4', init_command='SET SESSION "
                    "max_execution_time = 60000, innodb_lock_wait_timeout = 20', "
                    "program_name='data-platform-lab')"
                ),
                "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                "admin.rollback()",
                "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                "admin.rollback()",
                "admin.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "identities": [',
                "    {",
                '      "action": "create",',
                '      "privileges": [',
                '        "SELECT",',
                '        "INSERT",',
                '        "CREATE",',
                '        "ALTER",',
                '        "INDEX"',
                "      ],",
                '      "role": "writer",',
                '      "user": "***.dpl_writer"',
                "    },",
                "    {",
                '      "action": "create",',
                '      "privileges": [',
                '        "SELECT"',
                "      ],",
                '      "role": "reader",',
                '      "user": "***.dpl_reader"',
                "    }",
                "  ],",
                '  "status": "planned"',
                "}",
            ],
        },
        "identities --apply, then again": [
            {
                "argv": [
                    "identities",
                    "--apply",
                ],
                "calls": [
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.root', password='<TIDB_PASSWORD>', "
                        "database=None, ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`', None)",
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                    "admin.rollback()",
                    (
                        "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                        "('examplepfx.dpl_writer', '<generated password 1: 32 characters; "
                        "lower, upper, digit; 0 others>'))"
                    ),
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                    (
                        'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON '
                        "`example_db`.* TO %s@'%%'\", ('examplepfx.dpl_writer',))"
                    ),
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                    "admin.rollback()",
                    (
                        "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                        "('examplepfx.dpl_reader', '<generated password 2: 32 characters; "
                        "lower, upper, digit; 0 others>'))"
                    ),
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                    (
                        "admin.execute(\"GRANT SELECT ON `example_db`.* TO %s@'%%'\", "
                        "('examplepfx.dpl_reader',))"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', password='<generated "
                        "password 1: 32 characters; lower, upper, digit; 0 others>', "
                        "database='example_db', ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "writer.execute('SELECT 1', None)",
                    (
                        "writer.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                        "'Ssl_cipher')\", None)"
                    ),
                    "writer.execute('SHOW GRANTS', None)",
                    "writer.execute('SELECT VERSION()', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', password='<generated "
                        "password 2: 32 characters; lower, upper, digit; 0 others>', "
                        "database='example_db', ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "reader.execute('SELECT 1', None)",
                    (
                        "reader.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                        "'Ssl_cipher')\", None)"
                    ),
                    "reader.execute('SHOW GRANTS', None)",
                    "reader.execute('SELECT VERSION()', None)",
                    "admin.close()",
                    "writer.close()",
                    "reader.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "database": "example_db",',
                    '  "identities": [',
                    "    {",
                    '      "action": "create",',
                    '      "privileges": [',
                    '        "SELECT",',
                    '        "INSERT",',
                    '        "CREATE",',
                    '        "ALTER",',
                    '        "INDEX"',
                    "      ],",
                    '      "role": "writer",',
                    '      "user": "***.dpl_writer"',
                    "    },",
                    "    {",
                    '      "action": "create",',
                    '      "privileges": [',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "reader",',
                    '      "user": "***.dpl_reader"',
                    "    }",
                    "  ],",
                    '  "status": "applied",',
                    '  "verification": {',
                    '    "reader": {',
                    '      "database": "example_db",',
                    '      "privileges": [',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "reader",',
                    '      "round_trip_ms": 1.5,',
                    '      "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '      "status": "connected",',
                    '      "tls_cipher": true,',
                    '      "tls_version": "TLSv1.3"',
                    "    },",
                    '    "writer": {',
                    '      "database": "example_db",',
                    '      "privileges": [',
                    '        "ALTER",',
                    '        "CREATE",',
                    '        "INDEX",',
                    '        "INSERT",',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "writer",',
                    '      "round_trip_ms": 1.5,',
                    '      "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '      "status": "connected",',
                    '      "tls_cipher": true,',
                    '      "tls_version": "TLSv1.3"',
                    "    }",
                    "  }",
                    "}",
                ],
                "files": {
                    ".env.tidb": [
                        "TIDB_HOST=gateway01.example-region-1.prod.aws.tidbcloud.com",
                        "TIDB_DATABASE=example_db",
                        "TIDB_USER=examplepfx.root",
                        "TIDB_PASSWORD=<TIDB_PASSWORD>",
                        "TIDB_WRITER_USER=examplepfx.dpl_writer",
                        (
                            "TIDB_WRITER_PASSWORD=<generated password 1: 32 characters; lower, "
                            "upper, digit; 0 others>"
                        ),
                        "TIDB_READER_USER=examplepfx.dpl_reader",
                        (
                            "TIDB_READER_PASSWORD=<generated password 2: 32 characters; lower, "
                            "upper, digit; 0 others>"
                        ),
                    ],
                },
            },
            {
                "argv": [
                    "identities",
                    "--apply",
                ],
                "calls": [
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.root', password='<TIDB_PASSWORD>', "
                        "database=None, ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`', None)",
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', password='<generated "
                        "password 1: 32 characters; lower, upper, digit; 0 others>', "
                        "database='example_db', ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "writer.execute('SELECT 1', None)",
                    (
                        "writer.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                        "'Ssl_cipher')\", None)"
                    ),
                    "writer.execute('SHOW GRANTS', None)",
                    "writer.execute('SELECT VERSION()', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', password='<generated "
                        "password 2: 32 characters; lower, upper, digit; 0 others>', "
                        "database='example_db', ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "reader.execute('SELECT 1', None)",
                    (
                        "reader.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                        "'Ssl_cipher')\", None)"
                    ),
                    "reader.execute('SHOW GRANTS', None)",
                    "reader.execute('SELECT VERSION()', None)",
                    "admin.close()",
                    "writer.close()",
                    "reader.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "database": "example_db",',
                    '  "identities": [',
                    "    {",
                    '      "action": "unchanged",',
                    '      "privileges": [',
                    '        "SELECT",',
                    '        "INSERT",',
                    '        "CREATE",',
                    '        "ALTER",',
                    '        "INDEX"',
                    "      ],",
                    '      "role": "writer",',
                    '      "user": "***.dpl_writer"',
                    "    },",
                    "    {",
                    '      "action": "unchanged",',
                    '      "privileges": [',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "reader",',
                    '      "user": "***.dpl_reader"',
                    "    }",
                    "  ],",
                    '  "status": "applied",',
                    '  "verification": {',
                    '    "reader": {',
                    '      "database": "example_db",',
                    '      "privileges": [',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "reader",',
                    '      "round_trip_ms": 1.5,',
                    '      "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '      "status": "connected",',
                    '      "tls_cipher": true,',
                    '      "tls_version": "TLSv1.3"',
                    "    },",
                    '    "writer": {',
                    '      "database": "example_db",',
                    '      "privileges": [',
                    '        "ALTER",',
                    '        "CREATE",',
                    '        "INDEX",',
                    '        "INSERT",',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "writer",',
                    '      "round_trip_ms": 1.5,',
                    '      "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '      "status": "connected",',
                    '      "tls_cipher": true,',
                    '      "tls_version": "TLSv1.3"',
                    "    }",
                    "  }",
                    "}",
                ],
            },
        ],
        "identities --apply, an existing user without a password, then rotated": [
            {
                "argv": [
                    "identities",
                    "--apply",
                ],
                "calls": [
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.root', password='<TIDB_PASSWORD>', "
                        "database=None, ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`', None)",
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                    "admin.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "The writer user exists but TIDB_WRITER_PASSWORD is not '
                        'in .env.tidb; rerun with --rotate writer to set a new password.", '
                        '"status": "failed"}'
                    ),
                ],
            },
            {
                "argv": [
                    "identities",
                    "--apply",
                    "--rotate",
                    "writer",
                ],
                "calls": [
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.root', password='<TIDB_PASSWORD>', "
                        "database=None, ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`', None)",
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                    (
                        "admin.execute(\"ALTER USER %s@'%%' IDENTIFIED BY %s\", "
                        "('examplepfx.dpl_writer', '<generated password 1: 32 characters; "
                        "lower, upper, digit; 0 others>'))"
                    ),
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                    (
                        'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON '
                        "`example_db`.* TO %s@'%%'\", ('examplepfx.dpl_writer',))"
                    ),
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                    "admin.rollback()",
                    (
                        "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                        "('examplepfx.dpl_reader', '<TIDB_READER_PASSWORD>'))"
                    ),
                    "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                    (
                        "admin.execute(\"GRANT SELECT ON `example_db`.* TO %s@'%%'\", "
                        "('examplepfx.dpl_reader',))"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', password='<generated "
                        "password 1: 32 characters; lower, upper, digit; 0 others>', "
                        "database='example_db', ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                        "minimum_version=TLSv1_2, check_hostname=True, "
                        "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                        "write_timeout=120, autocommit=False, charset='utf8mb4', "
                        "init_command='SET SESSION max_execution_time = 60000, "
                        "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                    ),
                    "writer.execute('SELECT 1', None)",
                    (
                        "writer.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                        "'Ssl_cipher')\", None)"
                    ),
                    "writer.execute('SHOW GRANTS', None)",
                    "writer.execute('SELECT VERSION()', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    "reader.execute('SELECT 1', None)",
                    (
                        "reader.execute(\"SHOW STATUS WHERE Variable_name IN ('Ssl_version', "
                        "'Ssl_cipher')\", None)"
                    ),
                    "reader.execute('SHOW GRANTS', None)",
                    "reader.execute('SELECT VERSION()', None)",
                    "admin.close()",
                    "writer.close()",
                    "reader.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "database": "example_db",',
                    '  "identities": [',
                    "    {",
                    '      "action": "rotate",',
                    '      "privileges": [',
                    '        "SELECT",',
                    '        "INSERT",',
                    '        "CREATE",',
                    '        "ALTER",',
                    '        "INDEX"',
                    "      ],",
                    '      "role": "writer",',
                    '      "user": "***.dpl_writer"',
                    "    },",
                    "    {",
                    '      "action": "create",',
                    '      "privileges": [',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "reader",',
                    '      "user": "***.dpl_reader"',
                    "    }",
                    "  ],",
                    '  "status": "applied",',
                    '  "verification": {',
                    '    "reader": {',
                    '      "database": "example_db",',
                    '      "privileges": [',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "reader",',
                    '      "round_trip_ms": 1.5,',
                    '      "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '      "status": "connected",',
                    '      "tls_cipher": true,',
                    '      "tls_version": "TLSv1.3"',
                    "    },",
                    '    "writer": {',
                    '      "database": "example_db",',
                    '      "privileges": [',
                    '        "ALTER",',
                    '        "CREATE",',
                    '        "INDEX",',
                    '        "INSERT",',
                    '        "SELECT"',
                    "      ],",
                    '      "role": "writer",',
                    '      "round_trip_ms": 1.5,',
                    '      "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '      "status": "connected",',
                    '      "tls_cipher": true,',
                    '      "tls_version": "TLSv1.3"',
                    "    }",
                    "  }",
                    "}",
                ],
                "files": {
                    ".env.tidb": [
                        "TIDB_HOST=gateway01.example-region-1.prod.aws.tidbcloud.com",
                        "TIDB_DATABASE=example_db",
                        "TIDB_USER=examplepfx.root",
                        "TIDB_PASSWORD=<TIDB_PASSWORD>",
                        "TIDB_WRITER_USER=examplepfx.dpl_writer",
                        "TIDB_READER_USER=examplepfx.dpl_reader",
                        "TIDB_READER_PASSWORD=<TIDB_READER_PASSWORD>",
                        (
                            "TIDB_WRITER_PASSWORD=<generated password 1: 32 characters; lower, "
                            "upper, digit; 0 others>"
                        ),
                    ],
                },
            },
        ],
        "identities --apply, extra and missing privileges": {
            "argv": [
                "identities",
                "--apply",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.root', password='<TIDB_PASSWORD>', "
                    "database=None, ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                    "minimum_version=TLSv1_2, check_hostname=True, verify_mode=CERT_REQUIRED), "
                    "connect_timeout=10, read_timeout=120, write_timeout=120, "
                    "autocommit=False, charset='utf8mb4', init_command='SET SESSION "
                    "max_execution_time = 60000, innodb_lock_wait_timeout = 20', "
                    "program_name='data-platform-lab')"
                ),
                "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`', None)",
                "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
                (
                    'admin.execute("GRANT INSERT, CREATE, ALTER, INDEX ON `example_db`.* TO '
                    "%s@'%%'\", ('examplepfx.dpl_writer',))"
                ),
                "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                "admin.execute(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
                "admin.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The reader user holds extra privileges: DELETE.", '
                    '"status": "failed"}'
                ),
            ],
        },
        "identities, an administrator without a prefix": {
            "argv": [
                "identities",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "TiDB settings for the admin role are incomplete or '
                    'invalid.", "invalid": ["TIDB_USER"], "missing": [], "status": '
                    '"failed"}'
                ),
            ],
        },
        "capabilities": {
            "argv": [
                "capabilities",
                "--output",
                "out/capabilities.json",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "reader.execute('SELECT VERSION()', None)",
                "reader.execute('SELECT 6 * 7, DATABASE()', None)",
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "reader.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)', None)",
                "reader.rollback()",
                "reader.close()",
                (
                    "reader.execute(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.execute('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
                    "%s), VEC_DIMS(%s)', "
                    "('[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.1376"
                    "953125,-0.234375,0.650390625]', "
                    "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.120117"
                    "1875,-0.3232421875,-0.3369140625]', "
                    "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769"
                    "53125,-0.234375,0.650390625]', "
                    "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.120117"
                    "1875,-0.3232421875,-0.3369140625]', "
                    "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769"
                    "53125,-0.234375,0.650390625]'))"
                ),
                "reader.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "capabilities": {',
                '    "columnar-analytics": {',
                '      "documented": "documented",',
                '      "observed": "skipped"',
                "    },",
                '    "document-store": {',
                '      "documented": "unsupported",',
                '      "observed": "skipped"',
                "    },",
                '    "full-text-search": {',
                '      "documented": "documented",',
                '      "observed": "skipped"',
                "    },",
                '    "json-documents": {',
                '      "documented": "verified",',
                '      "observed": "verified"',
                "    },",
                '    "relational-sql": {',
                '      "documented": "verified",',
                '      "observed": "verified"',
                "    },",
                '    "transactions": {',
                '      "documented": "verified",',
                '      "observed": "skipped"',
                "    },",
                '    "vector-index": {',
                '      "documented": "verified",',
                '      "observed": "skipped"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "verified",',
                '      "observed": "failed"',
                "    }",
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "server 8.0.11-TiDB-v0.0.0-example",',
                '      "elapsed_ms": 1.5,',
                '      "error_code": null,',
                '      "probe": "select",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "relational-sql",',
                ('      "detail": "the server refused a write by the reader (MySQL error 1142)",'),
                '      "elapsed_ms": 1.5,',
                '      "error_code": null,',
                '      "probe": "reader-cannot-write",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                (
                    '      "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as '
                    'documented",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_code": null,',
                '      "probe": "json-functions",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                '      "detail": "cosine distance differs from the exact value",',
                '      "elapsed_ms": 1.5,',
                '      "error_code": null,',
                '      "probe": "vector-functions",',
                '      "status": "failed"',
                "    }",
                "  ],",
                '  "provider": "tidb-starter"',
                "}",
            ],
            "files": {
                "out/capabilities.json": [
                    "{",
                    '  "capabilities": {',
                    '    "columnar-analytics": {',
                    '      "documented": "documented",',
                    '      "observed": "skipped"',
                    "    },",
                    '    "document-store": {',
                    '      "documented": "unsupported",',
                    '      "observed": "skipped"',
                    "    },",
                    '    "full-text-search": {',
                    '      "documented": "documented",',
                    '      "observed": "skipped"',
                    "    },",
                    '    "json-documents": {',
                    '      "documented": "verified",',
                    '      "observed": "verified"',
                    "    },",
                    '    "relational-sql": {',
                    '      "documented": "verified",',
                    '      "observed": "verified"',
                    "    },",
                    '    "transactions": {',
                    '      "documented": "verified",',
                    '      "observed": "skipped"',
                    "    },",
                    '    "vector-index": {',
                    '      "documented": "verified",',
                    '      "observed": "skipped"',
                    "    },",
                    '    "vector-similarity": {',
                    '      "documented": "verified",',
                    '      "observed": "failed"',
                    "    }",
                    "  },",
                    '  "probes": [',
                    "    {",
                    '      "capability": "relational-sql",',
                    '      "detail": "server 8.0.11-TiDB-v0.0.0-example",',
                    '      "elapsed_ms": 1.5,',
                    '      "error_code": null,',
                    '      "probe": "select",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "relational-sql",',
                    (
                        '      "detail": "the server refused a write by the reader (MySQL '
                        'error 1142)",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "error_code": null,',
                    '      "probe": "reader-cannot-write",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "json-documents",',
                    (
                        '      "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave '
                        'as documented",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "error_code": null,',
                    '      "probe": "json-functions",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "vector-similarity",',
                    '      "detail": "cosine distance differs from the exact value",',
                    '      "elapsed_ms": 1.5,',
                    '      "error_code": null,',
                    '      "probe": "vector-functions",',
                    '      "status": "failed"',
                    "    }",
                    "  ],",
                    '  "provider": "tidb-starter"',
                    "}",
                ],
            },
        },
        "capabilities, a version that is not TiDB": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "reader.execute('SELECT VERSION()', None)",
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "reader.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)', None)",
                "reader.rollback()",
                "reader.close()",
                (
                    "reader.execute(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.execute('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
                    "%s), VEC_DIMS(%s)', "
                    "('[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.1376"
                    "953125,-0.234375,0.650390625]', "
                    "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.120117"
                    "1875,-0.3232421875,-0.3369140625]', "
                    "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769"
                    "53125,-0.234375,0.650390625]', "
                    "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.120117"
                    "1875,-0.3232421875,-0.3369140625]', "
                    "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769"
                    "53125,-0.234375,0.650390625]'))"
                ),
                "reader.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "capabilities": {',
                '    "columnar-analytics": {',
                '      "documented": "documented",',
                '      "observed": "skipped"',
                "    },",
                '    "document-store": {',
                '      "documented": "unsupported",',
                '      "observed": "skipped"',
                "    },",
                '    "full-text-search": {',
                '      "documented": "documented",',
                '      "observed": "skipped"',
                "    },",
                '    "json-documents": {',
                '      "documented": "verified",',
                '      "observed": "verified"',
                "    },",
                '    "relational-sql": {',
                '      "documented": "verified",',
                '      "observed": "failed"',
                "    },",
                '    "transactions": {',
                '      "documented": "verified",',
                '      "observed": "skipped"',
                "    },",
                '    "vector-index": {',
                '      "documented": "verified",',
                '      "observed": "skipped"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "verified",',
                '      "observed": "failed"',
                "    }",
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "the server does not identify as TiDB",',
                '      "elapsed_ms": 1.5,',
                '      "error_code": null,',
                '      "probe": "select",',
                '      "status": "failed"',
                "    },",
                "    {",
                '      "capability": "relational-sql",',
                ('      "detail": "the server refused a write by the reader (MySQL error 1142)",'),
                '      "elapsed_ms": 1.5,',
                '      "error_code": null,',
                '      "probe": "reader-cannot-write",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                (
                    '      "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as '
                    'documented",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_code": null,',
                '      "probe": "json-functions",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                '      "detail": "cosine distance differs from the exact value",',
                '      "elapsed_ms": 1.5,',
                '      "error_code": null,',
                '      "probe": "vector-functions",',
                '      "status": "failed"',
                "    }",
                "  ],",
                '  "provider": "tidb-starter"',
                "}",
            ],
        },
        "capabilities, provider not registered": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "reader.execute('SELECT VERSION()', None)",
                "reader.execute('SELECT 6 * 7, DATABASE()', None)",
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "reader.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)', None)",
                "reader.rollback()",
                "reader.close()",
                (
                    "reader.execute(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.execute('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
                    "%s), VEC_DIMS(%s)', "
                    "('[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.1376"
                    "953125,-0.234375,0.650390625]', "
                    "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.120117"
                    "1875,-0.3232421875,-0.3369140625]', "
                    "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769"
                    "53125,-0.234375,0.650390625]', "
                    "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.120117"
                    "1875,-0.3232421875,-0.3369140625]', "
                    "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769"
                    "53125,-0.234375,0.650390625]'))"
                ),
                "reader.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'tidb-starter'; known: .\"",
            "stdout": [],
        },
        "publish, preview": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "plan": {',
                (
                    '    "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                (
                    '    "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '    "dataset_id": "example-dataset.observations",',
                (
                    '    "ddl": "CREATE TABLE `observations__0123456789ab` (\\n  `geo` '
                    "VARCHAR(255) NOT NULL,\\n  `year` INT NOT NULL,\\n  `value` DOUBLE,\\n  "
                    'PRIMARY KEY (`geo`, `year`)\\n)",'
                ),
                '    "keys": [',
                '      "geo",',
                '      "year"',
                "    ],",
                (
                    '    "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '    "rows": 5,',
                '    "table": "observations__0123456789ab"',
                "  },",
                '  "status": "preview"',
                "}",
            ],
        },
        "publish, preview with the default cache": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                    "environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "plan": {',
                (
                    '    "catalog_sha256": '
                    '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                ),
                (
                    '    "content_sha256": '
                    '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                ),
                '    "dataset_id": "example-dataset.observations",',
                (
                    '    "ddl": "CREATE TABLE `observations__0123456789ab` (\\n  `geo` '
                    "VARCHAR(255) NOT NULL,\\n  `year` INT NOT NULL,\\n  `value` DOUBLE,\\n  "
                    'PRIMARY KEY (`geo`, `year`)\\n)",'
                ),
                '    "keys": [',
                '      "geo",',
                '      "year"',
                "    ],",
                (
                    '    "parquet_sha256": '
                    '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                ),
                '    "rows": 5,',
                '    "table": "observations__0123456789ab"',
                "  },",
                '  "status": "preview"',
                "}",
            ],
        },
        "publish, a refused pin": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "Expected a complete SHA-256.", "status": "failed"}',
            ],
        },
        "publish, archive settings missing": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "Archive settings are missing.", "invalid": [], '
                    '"missing": ["DPL_CURATED_BUCKET"], "status": "failed"}'
                ),
            ],
        },
        "publish, no resolver installed": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [],
            "exit": (
                "raised RuntimeError: No source resolver is installed; the data-platform-lab "
                "entry point installs one."
            ),
            "stdout": [],
        },
        "publish --apply, verify, publish again, tiflash --apply": [
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--batch-size",
                    "2",
                    "--receipt",
                    "out/receipt.json",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
                        "FROM information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, "
                        "%s, %s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', "
                        "'PERFORMANCE_SCHEMA', 'METRICS_SCHEMA'))"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) "
                        "* r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                        "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                        "t.TABLE_NAME = r.TABLE_NAME', None)"
                    ),
                    "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_publications` (\\n  "
                        "`dataset_id` VARCHAR(128) NOT NULL,\\n  `parquet_sha256` CHAR(64) NOT "
                        "NULL,\\n  `catalog_sha256` CHAR(64) NOT NULL,\\n  `content_sha256` "
                        "CHAR(64) NOT NULL,\\n  `table_name` VARCHAR(64) NOT NULL,\\n  "
                        "`row_count` BIGINT NOT NULL,\\n  `accepted_at` DATETIME(6) NOT "
                        "NULL,\\n  PRIMARY KEY (`dataset_id`, `parquet_sha256`),\\n  UNIQUE "
                        "KEY `uk_table_name` (`table_name`)\\n)', None)"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "writer.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "writer.execute('CREATE TABLE `observations__0123456789ab` (\\n  `geo` "
                        "VARCHAR(255) NOT NULL,\\n  `year` INT NOT NULL,\\n  `value` "
                        "DOUBLE,\\n  PRIMARY KEY (`geo`, `year`)\\n)', None)"
                    ),
                    (
                        "writer.executemany('INSERT INTO `observations__0123456789ab` (`geo`, "
                        "`year`, `value`) VALUES (%s, %s, %s)', (('AAA', 2020, 1.5), ('AAA', "
                        "2021, 2.5)))"
                    ),
                    (
                        "writer.executemany('INSERT INTO `observations__0123456789ab` (`geo`, "
                        "`year`, `value`) VALUES (%s, %s, %s)', (('BBB', 2020, None), ('BBB', "
                        "2021, 4.0)))"
                    ),
                    (
                        "writer.executemany('INSERT INTO `observations__0123456789ab` (`geo`, "
                        "`year`, `value`) VALUES (%s, %s, %s)', (('CCC', 2020, -0.5),))"
                    ),
                    (
                        "reader.execute('SELECT COLUMN_NAME, COLUMN_TYPE FROM "
                        "information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND "
                        "TABLE_NAME = %s ORDER BY ORDINAL_POSITION', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('SELECT `geo`, `year`, `value` FROM "
                        "`observations__0123456789ab`', None)"
                    ),
                    (
                        "writer.execute('INSERT INTO `dpl_publications` (`dataset_id`, "
                        "`parquet_sha256`, `catalog_sha256`, `content_sha256`, `table_name`, "
                        "`row_count`, `accepted_at`) VALUES (%s, %s, %s, %s, %s, %s, %s)', "
                        "('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b', "
                        "'observations__0123456789ab', 5, datetime.datetime(2026, 12, 7, 12, "
                        "0)))"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    "reader.execute('SELECT VERSION()', None)",
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "orphans": [],',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "tidb-starter",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.TABLES DATA_LENGTH + '
                        'INDEX_LENGTH (statistics)",'
                    ),
                    '        "metric": "row-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.000195,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 1048576',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "row-storage estimate x TiFlash REPLICA_COUNT '
                        'per replicated table",'
                    ),
                    '        "metric": "columnar-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 0',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 50000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "not exposed through SQL on Starter; read the '
                        "console's usage page\","
                    ),
                    '        "metric": "request-units",',
                    '        "period": "month",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": null,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "request-units",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 400,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.PROCESSLIST (this identity\'s '
                        'sessions)",'
                    ),
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0075,',
                    (
                        '        "source": '
                        '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": 3',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "rows": 5,',
                    '  "rows_written": 5,',
                    '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
                "files": {
                    "out/receipt.json": [
                        "{",
                        (
                            '  "catalog_sha256": '
                            '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'
                            '",'
                        ),
                        (
                            '  "content_sha256": '
                            '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b'
                            '",'
                        ),
                        '  "dataset_id": "example-dataset.observations",',
                        '  "finished_at": "2026-12-07T12:00:00+00:00",',
                        '  "gates": {',
                        '    "content-sha256": "passed",',
                        '    "ledger": "passed",',
                        '    "row-count": "passed",',
                        '    "schema": "passed"',
                        "  },",
                        '  "orphans": [],',
                        (
                            '  "parquet_sha256": '
                            '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'
                            '",'
                        ),
                        '  "provider": "tidb-starter",',
                        '  "quota_gate": {',
                        '    "action": "ok",',
                        '    "assessments": [',
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "estimated",',
                        '        "confirms_capacity": false,',
                        '        "limit": 5368709120,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        (
                            '        "method": "information_schema.TABLES DATA_LENGTH + '
                            'INDEX_LENGTH (statistics)",'
                        ),
                        '        "metric": "row-storage",',
                        '        "period": "instant",',
                        '        "provider": "tidb-starter",',
                        '        "ratio": 0.000195,',
                        (
                            '        "source": '
                            '"https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'
                        ),
                        '        "unit": "bytes",',
                        '        "used": 1048576',
                        "      },",
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "estimated",',
                        '        "confirms_capacity": false,',
                        '        "limit": 5368709120,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        (
                            '        "method": "row-storage estimate x TiFlash '
                            'REPLICA_COUNT per replicated table",'
                        ),
                        '        "metric": "columnar-storage",',
                        '        "period": "instant",',
                        '        "provider": "tidb-starter",',
                        '        "ratio": 0.0,',
                        (
                            '        "source": '
                            '"https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'
                        ),
                        '        "unit": "bytes",',
                        '        "used": 0',
                        "      },",
                        "      {",
                        '        "action": "unknown",',
                        '        "basis": null,',
                        '        "confirms_capacity": false,',
                        '        "limit": 50000000,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        (
                            '        "method": "not exposed through SQL on Starter; read '
                            "the console's usage page\","
                        ),
                        '        "metric": "request-units",',
                        '        "period": "month",',
                        '        "provider": "tidb-starter",',
                        '        "ratio": null,',
                        (
                            '        "source": '
                            '"https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'
                        ),
                        '        "unit": "request-units",',
                        '        "used": null',
                        "      },",
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "lower-bound",',
                        '        "confirms_capacity": false,',
                        '        "limit": 400,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        (
                            '        "method": "information_schema.PROCESSLIST (this '
                            "identity's sessions)\","
                        ),
                        '        "metric": "connections",',
                        '        "period": "instant",',
                        '        "provider": "tidb-starter",',
                        '        "ratio": 0.0075,',
                        (
                            '        "source": '
                            '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                        ),
                        '        "unit": "connections",',
                        '        "used": 3',
                        "      }",
                        "    ],",
                        '    "essential": false,',
                        '    "large": false',
                        "  },",
                        '  "rows": 5,',
                        '  "rows_written": 5,',
                        '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                        '  "started_at": "2026-12-07T12:00:00+00:00",',
                        '  "status": "published",',
                        '  "table": "observations__0123456789ab"',
                        "}",
                    ],
                },
            },
            {
                "argv": [
                    "verify",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--output",
                    "out/verify.json",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "reader.execute('SELECT COLUMN_NAME, COLUMN_TYPE FROM "
                        "information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND "
                        "TABLE_NAME = %s ORDER BY ORDINAL_POSITION', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('SELECT `geo`, `year`, `value` FROM "
                        "`observations__0123456789ab`', None)"
                    ),
                    "reader.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "accepted_at": "2026-12-07T12:00:00",',
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "rows": 5,',
                    '  "status": "verified",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
                "files": {
                    "out/verify.json": [
                        "{",
                        '  "accepted_at": "2026-12-07T12:00:00",',
                        (
                            '  "content_sha256": '
                            '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b'
                            '",'
                        ),
                        '  "dataset_id": "example-dataset.observations",',
                        '  "gates": {',
                        '    "content-sha256": "passed",',
                        '    "row-count": "passed",',
                        '    "schema": "passed"',
                        "  },",
                        '  "rows": 5,',
                        '  "status": "verified",',
                        '  "table": "observations__0123456789ab"',
                        "}",
                    ],
                },
            },
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--batch-size",
                    "2",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
                        "FROM information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, "
                        "%s, %s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', "
                        "'PERFORMANCE_SCHEMA', 'METRICS_SCHEMA'))"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) "
                        "* r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                        "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                        "t.TABLE_NAME = r.TABLE_NAME', None)"
                    ),
                    "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_publications` (\\n  "
                        "`dataset_id` VARCHAR(128) NOT NULL,\\n  `parquet_sha256` CHAR(64) NOT "
                        "NULL,\\n  `catalog_sha256` CHAR(64) NOT NULL,\\n  `content_sha256` "
                        "CHAR(64) NOT NULL,\\n  `table_name` VARCHAR(64) NOT NULL,\\n  "
                        "`row_count` BIGINT NOT NULL,\\n  `accepted_at` DATETIME(6) NOT "
                        "NULL,\\n  PRIMARY KEY (`dataset_id`, `parquet_sha256`),\\n  UNIQUE "
                        "KEY `uk_table_name` (`table_name`)\\n)', None)"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "writer.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "reader.execute('SELECT COLUMN_NAME, COLUMN_TYPE FROM "
                        "information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND "
                        "TABLE_NAME = %s ORDER BY ORDINAL_POSITION', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('SELECT `geo`, `year`, `value` FROM "
                        "`observations__0123456789ab`', None)"
                    ),
                    "reader.execute('SELECT VERSION()', None)",
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "orphans": [],',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "tidb-starter",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.TABLES DATA_LENGTH + '
                        'INDEX_LENGTH (statistics)",'
                    ),
                    '        "metric": "row-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.000195,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 1048576',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "row-storage estimate x TiFlash REPLICA_COUNT '
                        'per replicated table",'
                    ),
                    '        "metric": "columnar-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 0',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 50000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "not exposed through SQL on Starter; read the '
                        "console's usage page\","
                    ),
                    '        "metric": "request-units",',
                    '        "period": "month",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": null,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "request-units",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 400,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.PROCESSLIST (this identity\'s '
                        'sessions)",'
                    ),
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0075,',
                    (
                        '        "source": '
                        '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": 3',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "rows": 5,',
                    '  "rows_written": 0,',
                    '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "reused",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "tiflash",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--wait-seconds",
                    "0",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('SELECT REPLICA_COUNT FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    (
                        "writer.execute('ALTER TABLE `observations__0123456789ab` SET TIFLASH "
                        "REPLICA 1', None)"
                    ),
                    (
                        "reader.execute('SELECT AVAILABLE, PROGRESS FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('EXPLAIN SELECT /*+ "
                        "READ_FROM_STORAGE(TIKV[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('SELECT /*+ "
                        "READ_FROM_STORAGE(TIKV[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('EXPLAIN SELECT /*+ "
                        "READ_FROM_STORAGE(TIFLASH[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('SELECT /*+ "
                        "READ_FROM_STORAGE(TIFLASH[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "aggregate": "COUNT(*), SUM(value) GROUP BY geo",',
                    '  "engines": {',
                    '    "tiflash": {',
                    '      "elapsed_ms": 1.5,',
                    '      "groups": 3,',
                    '      "mpp": true,',
                    '      "uses_engine": true',
                    "    },",
                    '    "tikv": {',
                    '      "elapsed_ms": 1.5,',
                    '      "groups": 3,',
                    '      "mpp": false,',
                    '      "uses_engine": true',
                    "    }",
                    "  },",
                    '  "results_match": true,',
                    '  "status": "verified",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "tiflash",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--output",
                    "out/tiflash.json",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "reader.execute('SELECT AVAILABLE, PROGRESS FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('EXPLAIN SELECT /*+ "
                        "READ_FROM_STORAGE(TIKV[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('SELECT /*+ "
                        "READ_FROM_STORAGE(TIKV[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('EXPLAIN SELECT /*+ "
                        "READ_FROM_STORAGE(TIFLASH[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('SELECT /*+ "
                        "READ_FROM_STORAGE(TIFLASH[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    "reader.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "aggregate": "COUNT(*), SUM(value) GROUP BY geo",',
                    '  "engines": {',
                    '    "tiflash": {',
                    '      "elapsed_ms": 1.5,',
                    '      "groups": 3,',
                    '      "mpp": true,',
                    '      "uses_engine": true',
                    "    },",
                    '    "tikv": {',
                    '      "elapsed_ms": 1.5,',
                    '      "groups": 3,',
                    '      "mpp": false,',
                    '      "uses_engine": true',
                    "    }",
                    "  },",
                    '  "results_match": true,',
                    '  "status": "verified",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
                "files": {
                    "out/tiflash.json": [
                        "{",
                        '  "aggregate": "COUNT(*), SUM(value) GROUP BY geo",',
                        '  "engines": {',
                        '    "tiflash": {',
                        '      "elapsed_ms": 1.5,',
                        '      "groups": 3,',
                        '      "mpp": true,',
                        '      "uses_engine": true',
                        "    },",
                        '    "tikv": {',
                        '      "elapsed_ms": 1.5,',
                        '      "groups": 3,',
                        '      "mpp": false,',
                        '      "uses_engine": true',
                        "    }",
                        "  },",
                        '  "results_match": true,',
                        '  "status": "verified",',
                        '  "table": "observations__0123456789ab"',
                        "}",
                    ],
                },
            },
        ],
        "tiflash, engines disagree": [
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
                        "FROM information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, "
                        "%s, %s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', "
                        "'PERFORMANCE_SCHEMA', 'METRICS_SCHEMA'))"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) "
                        "* r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                        "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                        "t.TABLE_NAME = r.TABLE_NAME', None)"
                    ),
                    "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_publications` (\\n  "
                        "`dataset_id` VARCHAR(128) NOT NULL,\\n  `parquet_sha256` CHAR(64) NOT "
                        "NULL,\\n  `catalog_sha256` CHAR(64) NOT NULL,\\n  `content_sha256` "
                        "CHAR(64) NOT NULL,\\n  `table_name` VARCHAR(64) NOT NULL,\\n  "
                        "`row_count` BIGINT NOT NULL,\\n  `accepted_at` DATETIME(6) NOT "
                        "NULL,\\n  PRIMARY KEY (`dataset_id`, `parquet_sha256`),\\n  UNIQUE "
                        "KEY `uk_table_name` (`table_name`)\\n)', None)"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "writer.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "writer.execute('CREATE TABLE `observations__0123456789ab` (\\n  `geo` "
                        "VARCHAR(255) NOT NULL,\\n  `year` INT NOT NULL,\\n  `value` "
                        "DOUBLE,\\n  PRIMARY KEY (`geo`, `year`)\\n)', None)"
                    ),
                    (
                        "writer.executemany('INSERT INTO `observations__0123456789ab` (`geo`, "
                        "`year`, `value`) VALUES (%s, %s, %s)', (('AAA', 2020, 1.5), ('AAA', "
                        "2021, 2.5), ('BBB', 2020, None), ('BBB', 2021, 4.0), ('CCC', 2020, "
                        "-0.5)))"
                    ),
                    (
                        "reader.execute('SELECT COLUMN_NAME, COLUMN_TYPE FROM "
                        "information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND "
                        "TABLE_NAME = %s ORDER BY ORDINAL_POSITION', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('SELECT `geo`, `year`, `value` FROM "
                        "`observations__0123456789ab`', None)"
                    ),
                    (
                        "writer.execute('INSERT INTO `dpl_publications` (`dataset_id`, "
                        "`parquet_sha256`, `catalog_sha256`, `content_sha256`, `table_name`, "
                        "`row_count`, `accepted_at`) VALUES (%s, %s, %s, %s, %s, %s, %s)', "
                        "('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b', "
                        "'observations__0123456789ab', 5, datetime.datetime(2026, 12, 7, 12, "
                        "0)))"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    "reader.execute('SELECT VERSION()', None)",
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "orphans": [],',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "tidb-starter",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.TABLES DATA_LENGTH + '
                        'INDEX_LENGTH (statistics)",'
                    ),
                    '        "metric": "row-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.000195,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 1048576',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "row-storage estimate x TiFlash REPLICA_COUNT '
                        'per replicated table",'
                    ),
                    '        "metric": "columnar-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 0',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 50000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "not exposed through SQL on Starter; read the '
                        "console's usage page\","
                    ),
                    '        "metric": "request-units",',
                    '        "period": "month",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": null,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "request-units",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 400,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.PROCESSLIST (this identity\'s '
                        'sessions)",'
                    ),
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0075,',
                    (
                        '        "source": '
                        '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": 3',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "rows": 5,',
                    '  "rows_written": 5,',
                    '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "tiflash",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--wait-seconds",
                    "0",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('SELECT REPLICA_COUNT FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    (
                        "writer.execute('ALTER TABLE `observations__0123456789ab` SET TIFLASH "
                        "REPLICA 1', None)"
                    ),
                    (
                        "reader.execute('SELECT AVAILABLE, PROGRESS FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('EXPLAIN SELECT /*+ "
                        "READ_FROM_STORAGE(TIKV[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('SELECT /*+ "
                        "READ_FROM_STORAGE(TIKV[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('EXPLAIN SELECT /*+ "
                        "READ_FROM_STORAGE(TIFLASH[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    (
                        "reader.execute('SELECT /*+ "
                        "READ_FROM_STORAGE(TIFLASH[observations__0123456789ab]) */ `geo`, "
                        "COUNT(*), SUM(`value`) FROM `observations__0123456789ab` GROUP BY "
                        "`geo` ORDER BY `geo`', None)"
                    ),
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "TiKV and TiFlash returned different group counts.", '
                        '"status": "failed"}'
                    ),
                ],
            },
        ],
        "tiflash, replica unavailable": [
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
                        "FROM information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, "
                        "%s, %s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', "
                        "'PERFORMANCE_SCHEMA', 'METRICS_SCHEMA'))"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) "
                        "* r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                        "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                        "t.TABLE_NAME = r.TABLE_NAME', None)"
                    ),
                    "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_publications` (\\n  "
                        "`dataset_id` VARCHAR(128) NOT NULL,\\n  `parquet_sha256` CHAR(64) NOT "
                        "NULL,\\n  `catalog_sha256` CHAR(64) NOT NULL,\\n  `content_sha256` "
                        "CHAR(64) NOT NULL,\\n  `table_name` VARCHAR(64) NOT NULL,\\n  "
                        "`row_count` BIGINT NOT NULL,\\n  `accepted_at` DATETIME(6) NOT "
                        "NULL,\\n  PRIMARY KEY (`dataset_id`, `parquet_sha256`),\\n  UNIQUE "
                        "KEY `uk_table_name` (`table_name`)\\n)', None)"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "writer.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "writer.execute('CREATE TABLE `observations__0123456789ab` (\\n  `geo` "
                        "VARCHAR(255) NOT NULL,\\n  `year` INT NOT NULL,\\n  `value` "
                        "DOUBLE,\\n  PRIMARY KEY (`geo`, `year`)\\n)', None)"
                    ),
                    (
                        "writer.executemany('INSERT INTO `observations__0123456789ab` (`geo`, "
                        "`year`, `value`) VALUES (%s, %s, %s)', (('AAA', 2020, 1.5), ('AAA', "
                        "2021, 2.5), ('BBB', 2020, None), ('BBB', 2021, 4.0), ('CCC', 2020, "
                        "-0.5)))"
                    ),
                    (
                        "reader.execute('SELECT COLUMN_NAME, COLUMN_TYPE FROM "
                        "information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND "
                        "TABLE_NAME = %s ORDER BY ORDINAL_POSITION', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('SELECT `geo`, `year`, `value` FROM "
                        "`observations__0123456789ab`', None)"
                    ),
                    (
                        "writer.execute('INSERT INTO `dpl_publications` (`dataset_id`, "
                        "`parquet_sha256`, `catalog_sha256`, `content_sha256`, `table_name`, "
                        "`row_count`, `accepted_at`) VALUES (%s, %s, %s, %s, %s, %s, %s)', "
                        "('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b', "
                        "'observations__0123456789ab', 5, datetime.datetime(2026, 12, 7, 12, "
                        "0)))"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    "reader.execute('SELECT VERSION()', None)",
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "orphans": [],',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "tidb-starter",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.TABLES DATA_LENGTH + '
                        'INDEX_LENGTH (statistics)",'
                    ),
                    '        "metric": "row-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.000195,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 1048576',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "row-storage estimate x TiFlash REPLICA_COUNT '
                        'per replicated table",'
                    ),
                    '        "metric": "columnar-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 0',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 50000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "not exposed through SQL on Starter; read the '
                        "console's usage page\","
                    ),
                    '        "metric": "request-units",',
                    '        "period": "month",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": null,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "request-units",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 400,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.PROCESSLIST (this identity\'s '
                        'sessions)",'
                    ),
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0075,',
                    (
                        '        "source": '
                        '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": 3',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "rows": 5,',
                    '  "rows_written": 5,',
                    '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "tiflash",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--wait-seconds",
                    "12",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "reader.execute('SELECT AVAILABLE, PROGRESS FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    "time.sleep(5)",
                    (
                        "reader.execute('SELECT AVAILABLE, PROGRESS FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    "time.sleep(5)",
                    (
                        "reader.execute('SELECT AVAILABLE, PROGRESS FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    "time.sleep(5)",
                    (
                        "reader.execute('SELECT AVAILABLE, PROGRESS FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    "reader.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "No available TiFlash replica on '
                        'observations__0123456789ab within 12 s.", "status": "failed"}'
                    ),
                ],
            },
        ],
        "tiflash, nothing numeric": [
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
                        "FROM information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, "
                        "%s, %s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', "
                        "'PERFORMANCE_SCHEMA', 'METRICS_SCHEMA'))"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) "
                        "* r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                        "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                        "t.TABLE_NAME = r.TABLE_NAME', None)"
                    ),
                    "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_publications` (\\n  "
                        "`dataset_id` VARCHAR(128) NOT NULL,\\n  `parquet_sha256` CHAR(64) NOT "
                        "NULL,\\n  `catalog_sha256` CHAR(64) NOT NULL,\\n  `content_sha256` "
                        "CHAR(64) NOT NULL,\\n  `table_name` VARCHAR(64) NOT NULL,\\n  "
                        "`row_count` BIGINT NOT NULL,\\n  `accepted_at` DATETIME(6) NOT "
                        "NULL,\\n  PRIMARY KEY (`dataset_id`, `parquet_sha256`),\\n  UNIQUE "
                        "KEY `uk_table_name` (`table_name`)\\n)', None)"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "writer.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "writer.execute('CREATE TABLE `observations__0123456789ab` (\\n  `geo` "
                        "VARCHAR(255) NOT NULL,\\n  `year` VARCHAR(255) NOT NULL,\\n  `value` "
                        "TEXT,\\n  PRIMARY KEY (`geo`, `year`)\\n)', None)"
                    ),
                    (
                        "writer.executemany('INSERT INTO `observations__0123456789ab` (`geo`, "
                        "`year`, `value`) VALUES (%s, %s, %s)', (('AAA', '2020', 'x'),))"
                    ),
                    (
                        "reader.execute('SELECT COLUMN_NAME, COLUMN_TYPE FROM "
                        "information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND "
                        "TABLE_NAME = %s ORDER BY ORDINAL_POSITION', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('SELECT `geo`, `year`, `value` FROM "
                        "`observations__0123456789ab`', None)"
                    ),
                    (
                        "writer.execute('INSERT INTO `dpl_publications` (`dataset_id`, "
                        "`parquet_sha256`, `catalog_sha256`, `content_sha256`, `table_name`, "
                        "`row_count`, `accepted_at`) VALUES (%s, %s, %s, %s, %s, %s, %s)', "
                        "('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'9375aee2116db6763e21bd05c658cfb8a5e62fdf398bf0469d1e0b1a616e16e1', "
                        "'observations__0123456789ab', 1, datetime.datetime(2026, 12, 7, 12, "
                        "0)))"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    "reader.execute('SELECT VERSION()', None)",
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    (
                        '  "content_sha256": '
                        '"9375aee2116db6763e21bd05c658cfb8a5e62fdf398bf0469d1e0b1a616e16e1",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "orphans": [],',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "tidb-starter",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.TABLES DATA_LENGTH + '
                        'INDEX_LENGTH (statistics)",'
                    ),
                    '        "metric": "row-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.000195,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 1048576',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "row-storage estimate x TiFlash REPLICA_COUNT '
                        'per replicated table",'
                    ),
                    '        "metric": "columnar-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 0',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 50000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "not exposed through SQL on Starter; read the '
                        "console's usage page\","
                    ),
                    '        "metric": "request-units",',
                    '        "period": "month",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": null,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "request-units",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 400,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.PROCESSLIST (this identity\'s '
                        'sessions)",'
                    ),
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0075,',
                    (
                        '        "source": '
                        '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": 3',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false',
                    "  },",
                    '  "rows": 1,',
                    '  "rows_written": 1,',
                    '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "tiflash",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--wait-seconds",
                    "0",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('SELECT REPLICA_COUNT FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    (
                        "writer.execute('ALTER TABLE `observations__0123456789ab` SET TIFLASH "
                        "REPLICA 1', None)"
                    ),
                    (
                        "reader.execute('SELECT AVAILABLE, PROGRESS FROM "
                        "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() "
                        "AND TABLE_NAME = %s', ('observations__0123456789ab',))"
                    ),
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "The table has no numeric column to aggregate.", '
                        '"status": "failed"}'
                    ),
                ],
            },
        ],
        "verify and tiflash, nothing accepted": [
            {
                "argv": [
                    "verify",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    "reader.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "No accepted publication exists for these pins.", '
                        '"status": "failed"}'
                    ),
                ],
            },
            {
                "argv": [
                    "tiflash",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    "reader.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "Publish and accept the table before the TiFlash '
                        'pilot.", "status": "failed"}'
                    ),
                ],
            },
        ],
        "verify, different content": {
            "argv": [
                "verify",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                (
                    "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                    "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                ),
                (
                    "reader.execute('SELECT `dataset_id`, `parquet_sha256`, `catalog_sha256`, "
                    "`content_sha256`, `table_name`, `row_count`, `accepted_at` FROM "
                    "`dpl_publications` WHERE `dataset_id` = %s AND `parquet_sha256` = %s', "
                    "('example-dataset.observations', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                ),
                "reader.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The ledger records different content for these pins.", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publish --apply, quota stops non-essential, then essential": [
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
                        "FROM information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, "
                        "%s, %s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', "
                        "'PERFORMANCE_SCHEMA', 'METRICS_SCHEMA'))"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) "
                        "* r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                        "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                        "t.TABLE_NAME = r.TABLE_NAME', None)"
                    ),
                    "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                    "reader.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "Quota gate refused the publication '
                        '(stop-non-essential).", "status": "failed"}'
                    ),
                ],
            },
            {
                "argv": [
                    "publish",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--apply",
                    "--essential",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_reader', "
                        "password='<TIDB_READER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) "
                        "FROM information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, "
                        "%s, %s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', "
                        "'PERFORMANCE_SCHEMA', 'METRICS_SCHEMA'))"
                    ),
                    (
                        "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) "
                        "* r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                        "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                        "t.TABLE_NAME = r.TABLE_NAME', None)"
                    ),
                    "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                    "import_module('pymysql')",
                    (
                        "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.co"
                        "m', port=4000, user='examplepfx.dpl_writer', "
                        "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                        "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                        "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                        "read_timeout=120, write_timeout=120, autocommit=False, "
                        "charset='utf8mb4', init_command='SET SESSION max_execution_time = "
                        "60000, innodb_lock_wait_timeout = 20', "
                        "program_name='data-platform-lab')"
                    ),
                    (
                        "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_publications` (\\n  "
                        "`dataset_id` VARCHAR(128) NOT NULL,\\n  `parquet_sha256` CHAR(64) NOT "
                        "NULL,\\n  `catalog_sha256` CHAR(64) NOT NULL,\\n  `content_sha256` "
                        "CHAR(64) NOT NULL,\\n  `table_name` VARCHAR(64) NOT NULL,\\n  "
                        "`row_count` BIGINT NOT NULL,\\n  `accepted_at` DATETIME(6) NOT "
                        "NULL,\\n  PRIMARY KEY (`dataset_id`, `parquet_sha256`),\\n  UNIQUE "
                        "KEY `uk_table_name` (`table_name`)\\n)', None)"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "writer.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    (
                        "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "writer.execute('CREATE TABLE `observations__0123456789ab` (\\n  `geo` "
                        "VARCHAR(255) NOT NULL,\\n  `year` INT NOT NULL,\\n  `value` "
                        "DOUBLE,\\n  PRIMARY KEY (`geo`, `year`)\\n)', None)"
                    ),
                    (
                        "writer.executemany('INSERT INTO `observations__0123456789ab` (`geo`, "
                        "`year`, `value`) VALUES (%s, %s, %s)', (('AAA', 2020, 1.5), ('AAA', "
                        "2021, 2.5), ('BBB', 2020, None), ('BBB', 2021, 4.0), ('CCC', 2020, "
                        "-0.5)))"
                    ),
                    (
                        "reader.execute('SELECT COLUMN_NAME, COLUMN_TYPE FROM "
                        "information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND "
                        "TABLE_NAME = %s ORDER BY ORDINAL_POSITION', "
                        "('observations__0123456789ab',))"
                    ),
                    (
                        "reader.execute('SELECT `geo`, `year`, `value` FROM "
                        "`observations__0123456789ab`', None)"
                    ),
                    (
                        "writer.execute('INSERT INTO `dpl_publications` (`dataset_id`, "
                        "`parquet_sha256`, `catalog_sha256`, `content_sha256`, `table_name`, "
                        "`row_count`, `accepted_at`) VALUES (%s, %s, %s, %s, %s, %s, %s)', "
                        "('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b', "
                        "'observations__0123456789ab', 5, datetime.datetime(2026, 12, 7, 12, "
                        "0)))"
                    ),
                    (
                        "reader.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                        "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                    ),
                    (
                        "reader.execute('SELECT `dataset_id`, `parquet_sha256`, "
                        "`catalog_sha256`, `content_sha256`, `table_name`, `row_count`, "
                        "`accepted_at` FROM `dpl_publications` WHERE `dataset_id` = %s AND "
                        "`parquet_sha256` = %s', ('example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                    ),
                    "reader.execute('SELECT VERSION()', None)",
                    "reader.close()",
                    "writer.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    (
                        '  "content_sha256": '
                        '"fa28dc5baa294f74ed9822a49adf5d42a174b306fee4ef70807d89699caeb58b",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "content-sha256": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "orphans": [],',
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "tidb-starter",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "stop-non-essential",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.TABLES DATA_LENGTH + '
                        'INDEX_LENGTH (statistics)",'
                    ),
                    '        "metric": "row-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.968575,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 5200000000',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 5368709120,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "row-storage estimate x TiFlash REPLICA_COUNT '
                        'per replicated table",'
                    ),
                    '        "metric": "columnar-storage",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "bytes",',
                    '        "used": 0',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 50000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "not exposed through SQL on Starter; read the '
                        "console's usage page\","
                    ),
                    '        "metric": "request-units",',
                    '        "period": "month",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": null,',
                    ('        "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",'),
                    '        "unit": "request-units",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 400,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "information_schema.PROCESSLIST (this identity\'s '
                        'sessions)",'
                    ),
                    '        "metric": "connections",',
                    '        "period": "instant",',
                    '        "provider": "tidb-starter",',
                    '        "ratio": 0.0075,',
                    (
                        '        "source": '
                        '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                    ),
                    '        "unit": "connections",',
                    '        "used": 3',
                    "      }",
                    "    ],",
                    '    "essential": true,',
                    '    "large": false',
                    "  },",
                    '  "rows": 5,',
                    '  "rows_written": 5,',
                    '  "server_version": "8.0.11-TiDB-v0.0.0-example",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
        ],
        "publish --apply, a large table": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
                "--essential",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                    "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, "
                    "%s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                    "'METRICS_SCHEMA'))"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                    "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                    "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                    "t.TABLE_NAME = r.TABLE_NAME', None)"
                ),
                "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                "reader.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate refused the publication (restrict-large).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publish --apply, the table refused": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
                "--apply",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                    "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, "
                    "%s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                    "'METRICS_SCHEMA'))"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                    "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                    "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                    "t.TABLE_NAME = r.TABLE_NAME', None)"
                ),
                "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_writer', "
                    "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_publications` (\\n  "
                    "`dataset_id` VARCHAR(128) NOT NULL,\\n  `parquet_sha256` CHAR(64) NOT "
                    "NULL,\\n  `catalog_sha256` CHAR(64) NOT NULL,\\n  `content_sha256` "
                    "CHAR(64) NOT NULL,\\n  `table_name` VARCHAR(64) NOT NULL,\\n  `row_count` "
                    "BIGINT NOT NULL,\\n  `accepted_at` DATETIME(6) NOT NULL,\\n  PRIMARY KEY "
                    "(`dataset_id`, `parquet_sha256`),\\n  UNIQUE KEY `uk_table_name` "
                    "(`table_name`)\\n)', None)"
                ),
                (
                    "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                    "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_publications',))"
                ),
                (
                    "writer.execute('SELECT `dataset_id`, `parquet_sha256`, `catalog_sha256`, "
                    "`content_sha256`, `table_name`, `row_count`, `accepted_at` FROM "
                    "`dpl_publications` WHERE `dataset_id` = %s AND `parquet_sha256` = %s', "
                    "('example-dataset.observations', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
                ),
                (
                    "writer.execute('SELECT COUNT(*) FROM information_schema.TABLES WHERE "
                    "TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', "
                    "('observations__0123456789ab',))"
                ),
                (
                    "writer.execute('CREATE TABLE `observations__0123456789ab` (\\n  `geo` "
                    "VARCHAR(255) NOT NULL,\\n  `year` INT NOT NULL,\\n  `value` DOUBLE,\\n  "
                    "PRIMARY KEY (`geo`, `year`)\\n)', None)"
                ),
                "writer.rollback()",
                "reader.close()",
                "writer.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"code": 1105, "error": "statement failed: the server reported an '
                    'internal error (MySQL error 1105).", "status": "failed"}'
                ),
            ],
        },
        "publish, duplicate keys": {
            "argv": [
                "publish",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--cache-root",
                "cache",
            ],
            "calls": [
                (
                    "resolver('example-dataset.observations', "
                    "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                    "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], root=<root>)"
                ),
            ],
            "exit": 4,
            "stdout": [
                '{"error": "The source has duplicate keys.", "status": "failed"}',
            ],
        },
        "quota": {
            "argv": [
                "quota",
                "--output",
                "out/quota.json",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                    "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, "
                    "%s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                    "'METRICS_SCHEMA'))"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                    "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                    "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                    "t.TABLE_NAME = r.TABLE_NAME', None)"
                ),
                "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                "reader.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "information_schema.TABLES DATA_LENGTH + INDEX_LENGTH '
                    '(statistics)",'
                ),
                '      "metric": "row-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.000195,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": 1048576',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "row-storage estimate x TiFlash REPLICA_COUNT per '
                    'replicated table",'
                ),
                '      "metric": "columnar-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.0,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": 0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "not exposed through SQL on Starter; read the '
                    "console's usage page\","
                ),
                '      "metric": "request-units",',
                '      "period": "month",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "request-units",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 400,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "information_schema.PROCESSLIST (this identity\'s sessions)",',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.0075,',
                '      "source": "https://docs.pingcap.com/tidbcloud/serverless-limitations/",',
                '      "unit": "connections",',
                '      "used": 3',
                "    }",
                "  ],",
                '  "provider": "tidb-starter"',
                "}",
            ],
            "files": {
                "out/quota.json": [
                    "{",
                    '  "assessments": [',
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "estimated",',
                    '      "confirms_capacity": false,',
                    '      "limit": 5368709120,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '      "method": "information_schema.TABLES DATA_LENGTH + '
                        'INDEX_LENGTH (statistics)",'
                    ),
                    '      "metric": "row-storage",',
                    '      "period": "instant",',
                    '      "provider": "tidb-starter",',
                    '      "ratio": 0.000195,',
                    '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                    '      "unit": "bytes",',
                    '      "used": 1048576',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "estimated",',
                    '      "confirms_capacity": false,',
                    '      "limit": 5368709120,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '      "method": "row-storage estimate x TiFlash REPLICA_COUNT per '
                        'replicated table",'
                    ),
                    '      "metric": "columnar-storage",',
                    '      "period": "instant",',
                    '      "provider": "tidb-starter",',
                    '      "ratio": 0.0,',
                    '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                    '      "unit": "bytes",',
                    '      "used": 0',
                    "    },",
                    "    {",
                    '      "action": "unknown",',
                    '      "basis": null,',
                    '      "confirms_capacity": false,',
                    '      "limit": 50000000,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '      "method": "not exposed through SQL on Starter; read the '
                        "console's usage page\","
                    ),
                    '      "metric": "request-units",',
                    '      "period": "month",',
                    '      "provider": "tidb-starter",',
                    '      "ratio": null,',
                    '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                    '      "unit": "request-units",',
                    '      "used": null',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "lower-bound",',
                    '      "confirms_capacity": false,',
                    '      "limit": 400,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '      "method": "information_schema.PROCESSLIST (this identity\'s '
                        'sessions)",'
                    ),
                    '      "metric": "connections",',
                    '      "period": "instant",',
                    '      "provider": "tidb-starter",',
                    '      "ratio": 0.0075,',
                    (
                        '      "source": '
                        '"https://docs.pingcap.com/tidbcloud/serverless-limitations/",'
                    ),
                    '      "unit": "connections",',
                    '      "used": 3',
                    "    }",
                    "  ],",
                    '  "provider": "tidb-starter"',
                    "}",
                ],
            },
        },
        "quota, writer": {
            "argv": [
                "quota",
                "--role",
                "writer",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_writer', "
                    "password='<TIDB_WRITER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                (
                    "writer.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                    "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, "
                    "%s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                    "'METRICS_SCHEMA'))"
                ),
                (
                    "writer.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                    "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                    "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                    "t.TABLE_NAME = r.TABLE_NAME', None)"
                ),
                "writer.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                "writer.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "information_schema.TABLES DATA_LENGTH + INDEX_LENGTH '
                    '(statistics)",'
                ),
                '      "metric": "row-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.000195,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": 1048576',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "row-storage estimate x TiFlash REPLICA_COUNT per '
                    'replicated table",'
                ),
                '      "metric": "columnar-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.0,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": 0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "not exposed through SQL on Starter; read the '
                    "console's usage page\","
                ),
                '      "metric": "request-units",',
                '      "period": "month",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "request-units",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 400,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "information_schema.PROCESSLIST (this identity\'s sessions)",',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.0075,',
                '      "source": "https://docs.pingcap.com/tidbcloud/serverless-limitations/",',
                '      "unit": "connections",',
                '      "used": 3',
                "    }",
                "  ],",
                '  "provider": "tidb-starter"',
                "}",
            ],
        },
        "quota, a figure refused": {
            "argv": [
                "quota",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                    "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, "
                    "%s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                    "'METRICS_SCHEMA'))"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                    "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                    "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                    "t.TABLE_NAME = r.TABLE_NAME', None)"
                ),
                "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                "reader.rollback()",
                "reader.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "information_schema.TABLES DATA_LENGTH + INDEX_LENGTH '
                    '(statistics)",'
                ),
                '      "metric": "row-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.000195,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": 1048576',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "row-storage estimate x TiFlash REPLICA_COUNT per '
                    'replicated table",'
                ),
                '      "metric": "columnar-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": 0.0,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": 0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "not exposed through SQL on Starter; read the '
                    "console's usage page\","
                ),
                '      "metric": "request-units",',
                '      "period": "month",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "request-units",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 400,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not measured: a privilege the identity lacks is required",',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/serverless-limitations/",',
                '      "unit": "connections",',
                '      "used": null',
                "    }",
                "  ],",
                '  "provider": "tidb-starter"',
                "}",
            ],
        },
        "quota, cannot connect": {
            "argv": [
                "quota",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not measured: cannot connect to the server",',
                '      "metric": "row-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 5368709120,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not measured: cannot connect to the server",',
                '      "metric": "columnar-storage",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 50000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "not exposed through SQL on Starter; read the '
                    "console's usage page\","
                ),
                '      "metric": "request-units",',
                '      "period": "month",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",',
                '      "unit": "request-units",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 400,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not measured: cannot connect to the server",',
                '      "metric": "connections",',
                '      "period": "instant",',
                '      "provider": "tidb-starter",',
                '      "ratio": null,',
                '      "source": "https://docs.pingcap.com/tidbcloud/serverless-limitations/",',
                '      "unit": "connections",',
                '      "used": null',
                "    }",
                "  ],",
                '  "provider": "tidb-starter"',
                "}",
            ],
        },
        "quota, admin role": {
            "argv": [
                "quota",
                "--role",
                "admin",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab tidb quota [-h] [--role {reader,writer}] "
                    "[--output OUTPUT]"
                ),
                (
                    "data-platform-lab tidb quota: error: argument --role: invalid choice: "
                    "'admin' (choose from reader, writer)"
                ),
            ],
        },
        "quota, provider not registered": {
            "argv": [
                "quota",
            ],
            "calls": [
                "import_module('pymysql')",
                (
                    "pymysql.connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                    "port=4000, user='examplepfx.dpl_reader', "
                    "password='<TIDB_READER_PASSWORD>', database='example_db', "
                    "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                    "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                    "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                    "init_command='SET SESSION max_execution_time = 60000, "
                    "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                    "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, "
                    "%s)', ('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                    "'METRICS_SCHEMA'))"
                ),
                (
                    "reader.execute('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                    "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                    "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                    "t.TABLE_NAME = r.TABLE_NAME', None)"
                ),
                "reader.execute('SELECT COUNT(*) FROM information_schema.PROCESSLIST', None)",
                "reader.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'tidb-starter' in measurements.\"",
            "stdout": [],
        },
    },
}


CLI_MODULES = SimpleNamespace(
    support=connectors_cli_support,
    config_cli=connectors_config_cli,
    tidb_cli=connectors_tidb_cli,
    client=mysql_client,
    capabilities=connectors_capabilities,
    identities=connectors_identities,
    quota=connectors_quota,
    publication=mysql_publication,
    model=core_providers,
    tables=core_tables,
    errors=core_errors,
)
"""This package's modules, in the roles the scenarios give the lab's."""
CLI_CASES = [(scenario, case) for scenario, cases in CLI_FROZEN.items() for case in cases]
LAB_CACHE = Path.home() / ".cache/data-platform-lab/research"
"""The lab's research cache: what the lab's root sets ``DEFAULT_CACHE`` to."""
CLASSES = (string.ascii_lowercase, string.ascii_uppercase, string.digits)
"""The character classes every generated password contains."""


@pytest.fixture(scope="module")
def cli_reports(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, Any]]:
    """Every scenario run once on this package's modules in lab mode; all is restored afterwards.

    Lab mode sets ``DEFAULT_CACHE`` to the lab's research cache, as the lab's root does.
    ``register`` empties the registry and installs the given providers with
    ``install_providers``, as a deployment does.
    """
    root = tmp_path_factory.mktemp("cli")
    saved = provider_registry.REGISTRATIONS, provider_registry._registered
    cache = connectors_cli_support.DEFAULT_CACHE

    def register(providers: Any) -> None:
        provider_registry.REGISTRATIONS = ExtensionPoint("test providers")
        provider_registry._registered = {}
        provider_registry.install_providers(providers)

    connectors_cli_support.DEFAULT_CACHE = LAB_CACHE
    try:
        return {
            name: run(CLI_MODULES, root / name, register) for name, run in CLI_SCENARIOS.items()
        }
    finally:
        provider_registry.REGISTRATIONS, provider_registry._registered = saved
        connectors_cli_support.DEFAULT_CACHE = cache


@pytest.mark.parametrize(("scenario", "case"), CLI_CASES)
def test_cli_calls_output_and_exit_codes_are_frozen(
    cli_reports: dict[str, dict[str, Any]], scenario: str, case: str
) -> None:
    assert cli_reports[scenario][case] == CLI_FROZEN[scenario][case]


def test_every_cli_case_is_frozen(cli_reports: dict[str, dict[str, Any]]) -> None:
    assert {name: set(cases) for name, cases in cli_reports.items()} == {
        name: set(cases) for name, cases in CLI_FROZEN.items()
    }


def test_no_secret_is_frozen() -> None:
    """No password, key or secret of the scenarios appears; passwords appear as their shape only.

    A 32-character token that mixes all three classes would be a generated password; the
    alphabet itself is the one exception, frozen on purpose.
    """
    text = repr(CLI_FROZEN)
    for value in (*PASSWORDS, KEY, SECRET, SERVER_TEXT):
        assert value not in text
    alphabet = string.ascii_letters + string.digits
    for token in re.findall(r"[A-Za-z0-9]{32,}", text):
        if token == alphabet:
            continue
        classes = [any(char in members for char in token) for members in CLASSES]
        assert not all(classes), "a generated password value was frozen"
    shape = "32 characters; lower, upper, digit; 0 others"
    assert text.count(f"<generated password 1: {shape}>") > 5


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
