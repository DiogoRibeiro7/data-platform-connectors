"""Byte-equality with data-platform-lab for the TiDB vector, identity, capability and quota modules.

The vector literals, float32 rounding and vector SQL, the user names, grants, refusals and
env-file keys of identity provisioning, every statement the capability probes and quota reads
send, and the reports and measurements they return must not change when the lab starts
importing these modules from here: TiDB already holds the probe tables, users and grants they
created, and the lab's reports and quota figures are compared with earlier ones. Every expected
value below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a ``git archive``
export of ``python/src`` with DataExcept 1.2.0) on Python 3.11, 3.12 and 3.14, which agreed,
and frozen here. The scenario code is shared: it is the code that ran against the lab. The probes,
provisioning and quota reads run against recording stand-ins for ``MySQLClient``; a generated
password is frozen as its length and character classes, never as a value. All inputs are
neutral examples.
"""

from __future__ import annotations

import hashlib
import math
import re
import string
import struct
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from decimal import Decimal
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_core.config import providers as core_providers
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors.providers import documented
from data_platform_connectors.providers import registry as provider_registry
from data_platform_connectors.relational.mysql import client as mysql_client
from data_platform_connectors.relational.tidb import capabilities as connectors_capabilities
from data_platform_connectors.relational.tidb import identities as connectors_identities
from data_platform_connectors.relational.tidb import quota as connectors_quota
from data_platform_connectors.relational.tidb import settings as tidb_settings
from data_platform_connectors.relational.tidb import vector as connectors_vector

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# tidb/vector.py, tidb/identities.py, tidb/capabilities.py and tidb/quota.py (with its
# mysql/client.py, config/tidb.py and config/providers.py) at SOURCE_COMMIT. Each scenario takes
# ``modules``, the modules it drives in the roles the lab's play (``vector``, ``identities``,
# ``capabilities``, ``quota``, ``client`` for ``MySQLError``, ``settings`` for ``TidbRole`` and
# ``resolve_tidb``, and ``model``, the provider model), a scratch directory, and ``register``,
# which makes a mapping of providers the registry that ``provider`` reads. Every input is a
# neutral example. A generated password is never logged: only its length and character classes.

LONG = 600
"""An argument or result whose ``repr`` is longer is logged as its length and SHA-256."""
HOST = "gateway01.example-region-1.prod.aws.tidbcloud.com"
PREFIX = "examplepfx"
DATABASE = "example_db"
CLOCK = "2026-12-07T12:00:00+00:00"
RUN_ID = "0123456789abcdef0123456789abcdef"
TIDB_VERSION = "8.0.11-TiDB-v0.0.0-example"
Answers = list[tuple[str, list[Any]]]


class _Log:
    """Every call made on a stand-in and every outcome, in order, as strings.

    Each key of ``hidden`` is replaced by its value in everything logged.
    """

    def __init__(self) -> None:
        self.log: list[str] = []
        self.hidden: dict[str, str] = {}

    def _scrub(self, text: str) -> str:
        for value, placeholder in self.hidden.items():
            text = text.replace(value, placeholder)
        return text

    def shown(self, value: Any) -> str:
        text = self._scrub(repr(value))
        if len(text) <= LONG:
            return text
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        return f"<{len(text)} characters, sha256 {digest}>"

    def add(self, line: str) -> None:
        self.log.append(self._scrub(line))

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        shown = [self.shown(item) for item in args]
        shown += [f"{key}={self.shown(item)}" for key, item in kwargs.items()]
        self.add(f"{name}({', '.join(shown)})")

    def step(self, function: Callable[[], Any]) -> Any:
        """Run ``function`` and log what it returned or raised; ``None`` if it raised."""
        try:
            result = function()
        except Exception as error:
            self.add(f"raised {type(error).__name__}: {error}")
            return None
        self.add(f"returned {self.shown(result)}")
        return result


def _outcome(function: Callable[[], Any]) -> str:
    """What ``function()`` returned or raised, as one line."""
    log = _Log()
    log.step(function)
    return log.log[0]


# Vectors: literals, parsing, float32 rounding and the SQL builders.

VECTOR_VALUES: list[Any] = [
    [0.5, -0.25, 1.0, 0.0],
    (1, -2, 3),
    [0.1, 1 / 3, 2 / 3],
    [1e-45, 5e-324, -0.0],
    [3.4028234663852886e38, 1e300, -1e-300],
    [16777217.0, 123456789.0, 1e-7, 1e16],
    [0.5] * 16_383,
    [],
    [0.5] * 16_384,
    [True],
    ["1"],
    [None],
    [math.nan],
    [-math.inf],
    "12",
]
VECTOR_TEXTS: list[Any] = [
    "[0.5,-0.25,1.0,0.0]",
    "  [ 1 , 2.5e-1 ,-.5, +2. ]  ",
    b"[1, 2.5e-1]",
    "[]",
    "[ ]",
    "[0.33300781,1E3,-0E-0]",
    "[1e999]",
    "[1,,2]",
    "1,2",
    "[a]",
    "[1] ; DROP",
    "[nan]",
    "[1,2",
    "[0x10]",
    b"\xff",
    7,
    None,
    [1.0],
]
FLOAT32_VALUES: list[Any] = [
    [0.33300781],
    [0.1, 1 / 3, -2 / 3],
    [16777217.0, 1e-46, 1e-40, -0.0],
    [3.4028234663852886e38],
    [1e39],
    [341 / 1024, -1.0, 1.0],
    [math.inf],
    [],
]
DIMENSIONS: list[Any] = [1, 8, 16_383, 0, 16_384, True, 8.0, "8"]
DISTANCE_SQL: list[tuple[Any, ...]] = [
    ("cosine", "embedding"),
    ("l2", "embedding"),
    ("cosine", "_x9"),
    ("dot", "embedding"),
    ("cosine", "bad name"),
    ("l2", "a" * 65),
    ("cosine", ""),
]
KNN_SQL: list[tuple[Any, ...]] = [
    ("dpl_probe_vectors", "id", "embedding", "cosine", 5),
    ("t", "pk", "e", "l2", 1),
    ("t", "pk", "e", "l2", 1_000),
    ("t", "pk", "e", "l2", 0),
    ("t", "pk", "e", "l2", 1_001),
    ("t", "pk", "e", "l2", True),
    ("t", "pk", "e", "l2", 5.0),
    ("t", "pk", "e", "l2", "5"),
    ("t; DROP", "id", "embedding", "cosine", 5),
    ("t", "id;", "embedding", "cosine", 5),
    ("t", "id", "embedding", "dot", 5),
]
INDEX_SQL: list[tuple[Any, ...]] = [
    ("dpl_probe_vectors", "vidx_probe_cosine", "embedding", "cosine"),
    ("t", "vidx", "embedding", "l2"),
    ("t", "bad index", "embedding", "cosine"),
    ("t", "vidx", "embedding", "dot"),
]


def _float32(vector: Any, values: Any) -> list[tuple[float, str]]:
    """Each float32-rounded component with its exact binary value (``float.hex``)."""
    return [(item, item.hex()) for item in vector.float32(values)]


def tidb_vector(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """Every helper of the TiDB vector module on valid and invalid inputs."""
    vector = modules.vector
    log = _Log()
    return {
        "vector_literal": [
            f"{log.shown(values)} {_outcome(partial(vector.vector_literal, values))}"
            for values in VECTOR_VALUES
        ],
        "parse_vector": [
            f"{text!r} {_outcome(partial(vector.parse_vector, text))}" for text in VECTOR_TEXTS
        ],
        "float32": [
            f"{values!r} {_outcome(partial(_float32, vector, values))}" for values in FLOAT32_VALUES
        ],
        "column_type": [
            f"{value!r} {_outcome(partial(vector.column_type, value))}" for value in DIMENSIONS
        ],
        "distance_sql": [
            f"{args!r} {_outcome(partial(vector.distance_sql, *args))}" for args in DISTANCE_SQL
        ],
        "knn_sql": [f"{args!r} {_outcome(partial(vector.knn_sql, *args))}" for args in KNN_SQL],
        "index_sql": [
            f"{args!r} {_outcome(partial(vector.index_sql, *args))}" for args in INDEX_SQL
        ],
        "module": [
            repr(vector.__all__),
            repr(vector.MAX_DIMENSIONS),
            repr(vector.synthetic_vectors(2, 3, seed="example")),
        ],
    }


# Identities: user names, grants, passwords and the env file, against a recording administrator.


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
def _hidden_passwords(modules: Any, log: _Log) -> Iterator[list[str]]:
    """Run the real generator, but log each password it returns by its shape only."""
    identities = modules.identities
    original = identities.generate_password
    generated: list[str] = []

    def generate_password(*args: Any, **kwargs: Any) -> str:
        value = str(original(*args, **kwargs))
        generated.append(value)
        log.hidden[value] = f"<generated password {len(generated)}: {_shape(value)}>"
        return value

    identities.generate_password = generate_password
    try:
        yield generated
    finally:
        identities.generate_password = original


class _Secrets:
    """A stand-in for :mod:`secrets`: ``choice`` takes the alphabet index ``pick(call)``."""

    def __init__(self, pick: Callable[[int], int]) -> None:
        self.pick = pick
        self.alphabets: list[str] = []
        self.calls = 0

    def choice(self, sequence: str) -> str:
        if sequence not in self.alphabets:
            self.alphabets.append(sequence)
        self.calls += 1
        return sequence[self.pick(self.calls - 1)]


def _generation(modules: Any, pick: Callable[[int], int], *args: Any) -> str:
    """The alphabet, the number of draws and the shape of ``generate_password(*args)``."""
    identities = modules.identities
    original = identities.secrets
    fake = _Secrets(pick)
    identities.secrets = fake
    try:
        value = identities.generate_password(*args)
    finally:
        identities.secrets = original
    return f"alphabets {fake.alphabets!r}; {fake.calls} draws; {_shape(value)}"


class _Admin:
    """The administrator's client: SHOW GRANTS answered from ``users``, every call recorded.

    CREATE USER adds a user with ``USAGE`` only and GRANT adds the grant line a server would
    show. A statement starting with a key of ``failures`` raises that error instead.
    """

    def __init__(
        self,
        log: _Log,
        error: Any,
        users: dict[str, list[str]],
        failures: dict[str, Exception],
    ) -> None:
        self.log = log
        self.error = error
        self.users = users
        self.failures = failures
        self.read_only = False

    def _fail(self, sql: str) -> None:
        for start, failure in self.failures.items():
            if sql.startswith(start):
                raise failure

    def query(self, *args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        self.log.record("admin.query", *args, **kwargs)
        sql, params = args[0], args[1]
        self._fail(sql)
        user = str(params[0])
        if user not in self.users:
            raise self.error("query", "no such grant", 1141)
        return [(grant,) for grant in self.users[user]]

    def execute(self, *args: Any, **kwargs: Any) -> int:
        self.log.record("admin.execute", *args, **kwargs)
        sql = args[0]
        self._fail(sql)
        if sql.startswith("CREATE USER"):
            user = str(args[1][0])
            self.users[user] = [f"GRANT USAGE ON *.* TO '{user}'@'%'"]
        elif sql.startswith("GRANT"):
            user = str(args[1][0])
            privileges, target = sql[len("GRANT ") :].split(" TO ")[0].split(" ON ")
            self.users[user].append(f"GRANT {privileges} ON {target} TO '{user}'@'%'")
        return 0


def _settings(modules: Any, role: str = "admin", **changes: str) -> Any:
    environ = {
        "TIDB_HOST": HOST,
        "TIDB_DATABASE": DATABASE,
        "TIDB_USER": f"{PREFIX}.root",
        "TIDB_PASSWORD": "example-admin-password",
        "TIDB_WRITER_USER": f"{PREFIX}.dpl_writer",
        "TIDB_WRITER_PASSWORD": "example-writer-password",
        **changes,
    }
    return modules.settings.resolve_tidb(modules.settings.TidbRole(role), environ=environ)


def _env_text(path: Path) -> str:
    return repr(path.read_bytes().decode("utf-8")) if path.exists() else "absent"


def _provision(
    modules: Any,
    directory: Path,
    runs: list[dict[str, Any]],
    *,
    users: dict[str, list[str]] | None = None,
    stored: str | None = None,
    failures: dict[str, Exception] | None = None,
    settings: Any = None,
) -> list[str]:
    """Each run of ``provision``: its calls, outcomes and descriptions, then the env file."""
    log = _Log()
    env_file = directory / ".env.tidb"
    directory.mkdir(parents=True)
    if stored is not None:
        env_file.write_bytes(stored.encode("utf-8"))
    admin = _Admin(log, modules.client.MySQLError, users or {}, failures or {})
    chosen = _settings(modules) if settings is None else settings
    roles = modules.settings.TidbRole
    with _hidden_passwords(modules, log):
        for run in runs:
            rotate = frozenset(roles(value) for value in run.get("rotate", ()))
            provision = partial(
                modules.identities.provision,
                admin,
                chosen,
                env_file,
                apply=run["apply"],
                rotate=rotate,
            )
            outcomes = log.step(provision)
            if outcomes is not None:
                log.add(f"described {[item.describe() for item in outcomes]!r}")
            log.add(f"{env_file.name}: {_env_text(env_file)}")
    return log.log


GRANTS: list[list[str]] = [
    ["GRANT USAGE ON *.* TO 'u'@'%'"],
    ["GRANT SELECT,INSERT ON `example_db`.* TO 'u'@'%'"],
    ["GRANT select, insert ,Create ON example_db.* TO 'u'@'%'"],
    ["GRANT SELECT ON `other_db`.* TO 'u'@'%'"],
    ["GRANT ALL PRIVILEGES ON *.* TO 'u'@'%'"],
    ["GRANT SELECT ON `example_db`.`t` TO 'u'@'%'"],
    ["grant delete on `example_db`.* to 'u'@'%'"],
    ["REVOKE SELECT ON `example_db`.* FROM 'u'@'%'", "not a grant", ""],
    ["GRANT 'role'@'%' TO 'u'@'%'"],
    [
        "GRANT USAGE ON *.* TO 'u'@'%'",
        "GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* TO 'u'@'%' WITH GRANT OPTION",
        "GRANT SELECT ON `example_db`.* TO 'u'@'%'",
    ],
    [],
]


def _granted(identities: Any, grants: list[str]) -> list[str]:
    return sorted(identities.granted_privileges(grants, DATABASE))


def tidb_identities(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """User names, grants, refusals and env-file updates of ``provision``, and the passwords."""
    identities = modules.identities
    error = modules.client.MySQLError
    writer, reader = f"{PREFIX}.dpl_writer", f"{PREFIX}.dpl_reader"
    apply, plan = {"apply": True}, {"apply": False}

    def usage(user: str) -> str:
        return f"GRANT USAGE ON *.* TO '{user}'@'%'"

    def full(user: str, privileges: str) -> list[str]:
        return [usage(user), f"GRANT {privileges} ON `example_db`.* TO '{user}'@'%'"]

    granted = {
        writer: full(writer, "SELECT,INSERT,CREATE,ALTER,INDEX"),
        reader: full(reader, "SELECT"),
    }
    both = (
        f"TIDB_WRITER_USER={writer}\nTIDB_WRITER_PASSWORD=example-writer-password\n"
        f"TIDB_READER_USER={reader}\nTIDB_READER_PASSWORD=example-reader-password\n"
    )
    cases: dict[str, dict[str, Any]] = {
        "plan, create, rerun and plan again": {"runs": [plan, apply, apply, plan]},
        "users exist without stored passwords": {
            "runs": [plan, apply],
            "users": {writer: [usage(writer)], reader: [usage(reader)]},
        },
        "rotate the writer whose password is not stored": {
            "runs": [{"apply": True, "rotate": ("writer",)}],
            "users": {writer: [usage(writer)], reader: [usage(reader)]},
        },
        "rotate both stored passwords": {
            "runs": [{"apply": True, "rotate": ("writer", "reader")}],
            "users": granted,
            "stored": both,
        },
        "plan a rotation": {
            "runs": [{"apply": False, "rotate": ("reader",)}],
            "users": granted,
            "stored": both,
        },
        "missing privileges are granted": {
            "runs": [apply, apply],
            "users": {writer: [usage(writer)], reader: [usage(reader)]},
            "stored": both,
        },
        "some privileges are missing": {
            "runs": [apply],
            "users": {writer: full(writer, "SELECT, INSERT"), reader: full(reader, "SELECT")},
            "stored": both,
        },
        "extra privileges are refused": {
            "runs": [plan, apply],
            "users": {writer: full(writer, "SELECT,INSERT,DELETE"), reader: full(reader, "SELECT")},
            "stored": both,
        },
        "global privileges count": {
            "runs": [apply],
            "users": {
                writer: granted[writer],
                reader: [*granted[reader], f"GRANT SELECT, UPDATE ON *.* TO '{reader}'@'%'"],
            },
            "stored": both,
        },
        "grants on another database are ignored": {
            "runs": [apply],
            "users": {
                writer: [usage(writer), f"GRANT ALL PRIVILEGES ON `other_db`.* TO '{writer}'@'%'"],
                reader: granted[reader],
            },
            "stored": both,
        },
        "the env file names another user": {
            "runs": [apply],
            "stored": f"TIDB_WRITER_USER={PREFIX}.someone_else\n",
        },
        "the env file names the user without a password": {
            "runs": [apply],
            "stored": f"# example\nTIDB_HOST={HOST}\nTIDB_WRITER_USER={writer}\n",
        },
        "stored passwords are reused": {"runs": [apply], "stored": both},
        "an empty user setting": {"runs": [apply], "stored": "TIDB_WRITER_USER=\n"},
        "a CRLF env file keeps its line endings": {
            "runs": [apply],
            "stored": "# example\r\nTIDB_DATABASE=example_db\r\n",
        },
        "a granted reader without a stored password": {
            "runs": [apply],
            "users": granted,
            "stored": f"TIDB_WRITER_USER={writer}\nTIDB_WRITER_PASSWORD=example-writer-password\n",
        },
        "the password is stored before CREATE USER fails": {
            "runs": [apply],
            "failures": {"CREATE USER": error("statement", "permission denied", 1227)},
        },
        "a failed GRANT after CREATE USER": {
            "runs": [apply],
            "failures": {"GRANT": error("statement", "permission denied", 1044)},
        },
        "SHOW GRANTS fails for another reason": {
            "runs": [apply],
            "failures": {"SHOW GRANTS": error("query", "the connection was lost", 2013)},
        },
        "the database cannot be created": {
            "runs": [apply],
            "failures": {"CREATE DATABASE": error("statement", "permission denied", 1044)},
        },
        "not the administrator": {
            "runs": [apply],
            "settings": _settings(modules, "writer"),
        },
        "an administrator without a prefix": {
            "runs": [apply],
            "settings": _settings(modules, TIDB_HOST="127.0.0.1", TIDB_USER="root"),
        },
        "the longest prefix": {
            "runs": [plan],
            "settings": _settings(modules, TIDB_USER="Abcdefghij0123456789.root"),
        },
        "another database": {
            "runs": [apply],
            "settings": _settings(modules, TIDB_DATABASE="other_example"),
        },
    }
    report: dict[str, Any] = {
        name: _provision(modules, root / f"identities-{index}", **case)
        for index, (name, case) in enumerate(cases.items())
    }
    report["granted_privileges"] = [
        f"{grants!r} {_outcome(partial(_granted, identities, grants))}" for grants in GRANTS
    ]
    roles = modules.settings.TidbRole
    outcome = identities.IdentityOutcome(roles.WRITER, writer, "create", ("SELECT",))
    report["module"] = [
        repr(identities.PRIVILEGES),
        repr(identities.SUFFIX),
        identities._GRANT.pattern,
        repr(outcome),
        repr(outcome.describe()),
        repr(identities.IdentityOutcome(roles.READER, "root", "unchanged", ()).describe()),
        f"{identities.ProvisioningError.__mro__[1].__name__}",
    ]
    report["generate_password"] = [
        _generation(modules, lambda call: (0, 26, 52)[call % 3]),
        _generation(modules, lambda call: 0 if call < 32 else (0, 26, 52)[call % 3]),
        _generation(modules, lambda call: (26, 52)[call % 2] if call < 32 else call % 62),
        _generation(modules, lambda call: (0, 26)[call % 2] if call < 32 else call % 62),
        _generation(modules, lambda call: (0, 26, 52)[call % 3], 3),
        _generation(modules, lambda call: call % 62, 62),
        _shape(identities.generate_password()),
        _shape(identities.generate_password(5)),
    ]
    return report


# Capabilities: every probe and report against recording stand-ins for the reader and writer.


class _Client:
    """A recording stand-in for ``MySQLClient`` named ``name``.

    Each query, statement or insert is answered by the first of ``answers`` whose text occurs
    in the call (its method and the repr of every argument): its next item, the last one
    repeating. An item that is an exception is raised. Without a match a query returns no rows,
    a statement 0 and an insert its row count. ``raw`` is what ``without_statement_check``
    returns.
    """

    def __init__(self, log: _Log, name: str, answers: Answers, raw: Any = None) -> None:
        self.log = log
        self.name = name
        self.answers = [(text, list(items)) for text, items in answers]
        self.raw = raw
        self.read_only = False

    def call(self, method: str, default: Any, *args: Any, **kwargs: Any) -> Any:
        self.log.record(f"{self.name}.{method}", *args, **kwargs)
        key = " ".join([method, *(repr(item) for item in args)])
        for text, items in self.answers:
            if text in key:
                item = items.pop(0) if len(items) > 1 else items[0]
                if isinstance(item, BaseException):
                    raise item
                return item
        return default

    def query(self, *args: Any, **kwargs: Any) -> Any:
        return self.call("query", [], *args, **kwargs)

    def execute(self, *args: Any, **kwargs: Any) -> Any:
        return self.call("execute", 0, *args, **kwargs)

    def insert_batches(self, *args: Any, **kwargs: Any) -> Any:
        return self.call("insert_batches", len(args[2]), *args, **kwargs)

    def server_version(self, *args: Any, **kwargs: Any) -> Any:
        return self.call("server_version", "", *args, **kwargs)

    def without_statement_check(self, *args: Any, **kwargs: Any) -> Any:
        self.log.record(f"{self.name}.without_statement_check", *args, **kwargs)
        return self.raw

    def close(self, *args: Any, **kwargs: Any) -> None:
        self.log.record(f"{self.name}.close", *args, **kwargs)

    @contextmanager
    def transaction(self, *args: Any, **kwargs: Any) -> Iterator[Any]:
        self.log.record(f"{self.name}.transaction", *args, **kwargs)
        try:
            yield SimpleNamespace(
                insert_many=partial(self.call, "transaction.insert_many", 1),
                execute=partial(self.call, "transaction.execute", 0),
                query=partial(self.call, "transaction.query", []),
            )
        except BaseException as error:
            self.log.add(f"{self.name}.transaction rolled back on {type(error).__name__}")
            raise
        self.log.add(f"{self.name}.transaction committed")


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


@contextmanager
def _clock(modules: Any, log: _Log) -> Iterator[None]:
    """The capabilities module with the fake clock and a fixed run ID (``uuid4().hex``)."""
    module = modules.capabilities
    saved = module.time, module.uuid
    module.time = _Time(log)
    module.uuid = SimpleNamespace(uuid4=lambda: SimpleNamespace(hex=RUN_ID))
    try:
        yield
    finally:
        module.time, module.uuid = saved


def _probe(
    modules: Any,
    run: Callable[[Any, Any], Any],
    reader: Answers | None = None,
    writer: Answers | None = None,
    raw: Answers | None = None,
) -> list[str]:
    """``run(reader, writer)`` against recording clients: every call, then the outcome."""
    log = _Log()
    raw_client = _Client(log, "raw", raw or [])
    reader_client = _Client(log, "reader", reader or [], raw_client)
    writer_client = _Client(log, "writer", writer or [])
    with _clock(modules, log):
        log.step(lambda: run(reader_client, writer_client))
    return log.log


def _discover(
    modules: Any, answers: dict[str, Answers], with_writer: bool = True, **options: Any
) -> tuple[list[str], Any]:
    """``discover`` against recording clients: every call, and the report it returned."""
    found: list[Any] = []

    def run(reader: Any, writer: Any) -> int:
        found.append(
            modules.capabilities.discover(reader, writer if with_writer else None, **options)
        )
        return len(found[0].results)

    return _probe(modules, run, **answers), found[0]


def _described(function: Callable[[], Any]) -> Any:
    """What ``function()`` returned, or the error it raised as one line."""
    try:
        return function()
    except Exception as error:
        return f"raised {type(error).__name__}: {error}"


def _cosine(a: Any, b: Any) -> float:
    dot = float(sum(x * y for x, y in zip(a, b, strict=True)))
    return 1.0 - dot / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)))


def _l2(a: Any, b: Any) -> float:
    return math.sqrt(sum((x - y) ** 2 for x, y in zip(a, b, strict=True)))


def _tidb_text(values: Any) -> str:
    """A vector as TiDB prints it: each component the shortest text that round-trips float32."""

    def text(value: float) -> str:
        for digits in range(1, 10):
            candidate = f"{value:.{digits}g}"
            if struct.unpack("<f", struct.pack("<f", float(candidate)))[0] == value:
                return candidate
        return repr(value)

    return "[" + ",".join(text(value) for value in values) + "]"


def _knn(vectors: Any, index: int, k: int) -> list[tuple[int, float]]:
    """The exact cosine k-NN of ``vectors[index]``, as a server would return it."""
    scored = sorted(
        ((item, round(_cosine(vectors[index], other), 7)) for item, other in enumerate(vectors)),
        key=lambda pair: (pair[1], pair[0]),
    )
    return scored[:k]


def tidb_provider(model: Any) -> Any:
    """A provider equal to the documented TiDB Cloud Starter profile, in ``model``'s classes."""
    capability, evidence = model.Capability, model.Evidence
    pricing = "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/"
    limits = "https://docs.pingcap.com/tidbcloud/serverless-limitations/"
    documented = (
        capability.RELATIONAL_SQL,
        capability.TRANSACTIONS,
        capability.DISTRIBUTED_TRANSACTIONS,
        capability.COLUMNAR_ANALYTICS,
        capability.JSON_DOCUMENTS,
        capability.VECTOR_STORAGE,
        capability.VECTOR_SIMILARITY,
        capability.VECTOR_INDEX,
        capability.FULL_TEXT_SEARCH,
    )
    quota = model.Quota
    return model.Provider(
        provider_id="tidb-starter",
        supplier="PingCAP",
        service="TiDB Cloud Starter (MySQL-compatible, distributed)",
        plan="Starter",
        env_file=None,
        capabilities={item: evidence.DOCUMENTED for item in documented},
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
        spending_guard="",
        docs=pricing,
        category="relational",
        engine="tidb",
        status=model.ProviderStatus.INACTIVE,
    )


def tidb_capabilities(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """Every probe's calls and result, ``discover`` and the reports it describes."""
    capabilities, vector = modules.capabilities, modules.vector
    error = modules.client.MySQLError
    lost = error("query", "the connection was lost", 2013)
    a, b = vector.synthetic_vectors(2, 8, seed="function-probe")
    functions = (round(_cosine(a, b), 7), round(_l2(a, b), 7), 8)
    expected = vector.synthetic_vectors(64, 8, seed="probe")
    stored = [(index, _tidb_text(item)) for index, item in enumerate(expected)]
    changed = [*stored[:3], (3, _tidb_text([0.5] * 8)), *stored[4:]]
    knn5, knn9 = _knn(expected, 5, 5), _knn(expected, 9, 5)
    tiflash_plan = [
        ("HashAgg_12", "1.00", "root", "", "funcs:count(Column#5)"),
        (
            "TableFullScan_10",
            "64.00",
            "mpp[tiflash]",
            "table:dpl_probe_vectors",
            "keep order:false",
        ),
    ]
    ann_plan = [
        ("TopN_9", "5.00", "root", "", "Column#3, offset:0, count:5"),
        (
            "TableFullScan_8",
            "5.00",
            "cop[tikv]",
            "table:dpl_probe_vectors",
            "annIndex:COSINE(embedding..)",
        ),
    ]
    tikv_plan = [("TableFullScan_8", "64.00", "cop[tikv]", "table:dpl_probe_vectors", "")]
    refused = error("statement", "permission denied", 1142)
    duplicate = error("batch insert", "a duplicate key", 1062)
    events = "transaction.insert_many 'dpl_probe_events'"
    vectors = "SELECT `id`, `embedding`"
    count_events = "SELECT COUNT(*) FROM `dpl_probe_events`"
    probes: dict[str, tuple[Callable[[Any, Any], Any], dict[str, Answers]]] = {
        "relational": (
            lambda r, w: capabilities.probe_relational(r).describe(),
            {"reader": [("server_version", [TIDB_VERSION]), ("6 * 7", [[(42, DATABASE)]])]},
        ),
        "relational, Decimal": (
            lambda r, w: capabilities.probe_relational(r).describe(),
            {"reader": [("server_version", [TIDB_VERSION]), ("6 * 7", [[(Decimal("42"), None)]])]},
        ),
        "relational, not TiDB": (
            lambda r, w: capabilities.probe_relational(r).describe(),
            {"reader": [("server_version", ["8.0.36"])]},
        ),
        "relational, wrong answer": (
            lambda r, w: capabilities.probe_relational(r).describe(),
            {"reader": [("server_version", [TIDB_VERSION]), ("6 * 7", [[(41, DATABASE)]])]},
        ),
        "relational, connection lost": (
            lambda r, w: capabilities.probe_relational(r).describe(),
            {"reader": [("server_version", [lost])]},
        ),
        "json functions": (
            lambda r, w: capabilities.probe_json_functions(r).describe(),
            {"reader": [("JSON_UNQUOTE", [[("gdp", "7.5", 1, 0)]])]},
        ),
        "json functions, extraction differs": (
            lambda r, w: capabilities.probe_json_functions(r).describe(),
            {"reader": [("JSON_UNQUOTE", [[("GDP", "7.5", 1, 0)]])]},
        ),
        "json functions, number differs": (
            lambda r, w: capabilities.probe_json_functions(r).describe(),
            {"reader": [("JSON_UNQUOTE", [[("gdp", "7.25", 1, 0)]])]},
        ),
        "json functions, predicates differ": (
            lambda r, w: capabilities.probe_json_functions(r).describe(),
            {"reader": [("JSON_UNQUOTE", [[("gdp", 7.5, 1, 1)]])]},
        ),
        "vector functions": (
            lambda r, w: capabilities.probe_vector_functions(r).describe(),
            {"reader": [("VEC_DIMS", [[functions]])]},
        ),
        "vector functions, cosine differs": (
            lambda r, w: capabilities.probe_vector_functions(r).describe(),
            {"reader": [("VEC_DIMS", [[(functions[0] + 2e-5, functions[1], 8)]])]},
        ),
        "vector functions, L2 differs": (
            lambda r, w: capabilities.probe_vector_functions(r).describe(),
            {"reader": [("VEC_DIMS", [[(functions[0], functions[1] - 2e-5, 8)]])]},
        ),
        "vector functions, dimensions differ": (
            lambda r, w: capabilities.probe_vector_functions(r).describe(),
            {"reader": [("VEC_DIMS", [[(functions[0], functions[1], 7)]])]},
        ),
        "read-only, refused 1142": (
            lambda r, w: capabilities.probe_read_only(r).describe(),
            {"raw": [("CREATE TABLE", [refused])]},
        ),
        "read-only, refused 1044": (
            lambda r, w: capabilities.probe_read_only(r).describe(),
            {"raw": [("CREATE TABLE", [error("statement", "access denied", 1044)])]},
        ),
        "read-only, refused 1227": (
            lambda r, w: capabilities.probe_read_only(r).describe(),
            {"raw": [("CREATE TABLE", [error("statement", "access denied", 1227)])]},
        ),
        "read-only, failed for another reason": (
            lambda r, w: capabilities.probe_read_only(r).describe(),
            {"raw": [("CREATE TABLE", [lost])]},
        ),
        "read-only, the write succeeded": (
            lambda r, w: capabilities.probe_read_only(r).describe(),
            {},
        ),
        "probe tables": (lambda r, w: capabilities._setup(w), {}),
        "transactions": (
            lambda r, w: capabilities.probe_transactions(w, RUN_ID).describe(),
            {
                "writer": [
                    (events, [1, 1, duplicate]),
                    (count_events, [[(0,)], [(2,)]]),
                ]
            },
        ),
        "transactions, rolled-back insert visible": (
            lambda r, w: capabilities.probe_transactions(w, RUN_ID).describe(),
            {"writer": [(events, [1]), (count_events, [[(1,)]])]},
        ),
        "transactions, committed rows missing": (
            lambda r, w: capabilities.probe_transactions(w, RUN_ID).describe(),
            {"writer": [(events, [1]), (count_events, [[(0,)], [(1,)]])]},
        ),
        "transactions, duplicate failed for another reason": (
            lambda r, w: capabilities.probe_transactions(w, RUN_ID).describe(),
            {"writer": [(events, [1, 1, lost]), (count_events, [[(0,)], [(2,)]])]},
        ),
        "transactions, partial write": (
            lambda r, w: capabilities.probe_transactions(w, RUN_ID).describe(),
            {"writer": [(events, [1]), (count_events, [[(0,)], [(2,)], [(3,)]])]},
        ),
        "json column": (
            lambda r, w: capabilities.probe_json_storage(w, RUN_ID).describe(),
            {"writer": [("`dpl_probe_documents`", [[(1,)]])]},
        ),
        "json column, filter differs": (
            lambda r, w: capabilities.probe_json_storage(w, RUN_ID).describe(),
            {"writer": [("`dpl_probe_documents`", [[(1,), (3,)]])]},
        ),
        "vector column, written once": (
            lambda r, w: capabilities.probe_vector_storage(w, r).describe(),
            {"reader": [(vectors, [stored])]},
        ),
        "vector column, already written, bytes": (
            lambda r, w: capabilities.probe_vector_storage(w, r).describe(),
            {
                "writer": [(vectors, [stored])],
                "reader": [(vectors, [[(i, t.encode()) for i, t in stored]])],
            },
        ),
        "vector column, a vector differs": (
            lambda r, w: capabilities.probe_vector_storage(w, r).describe(),
            {"writer": [(vectors, [stored])], "reader": [(vectors, [changed])]},
        ),
        "vector column, not a vector": (
            lambda r, w: capabilities.probe_vector_storage(w, r).describe(),
            {"writer": [(vectors, [stored])], "reader": [(vectors, [[(0, "x")]])]},
        ),
        "knn query": (
            lambda r, w: capabilities.probe_vector_search(r).describe(),
            {"reader": [("AS distance", [knn5])]},
        ),
        "knn query, not its own nearest": (
            lambda r, w: capabilities.probe_vector_search(r).describe(),
            {"reader": [("AS distance", [knn9])]},
        ),
        "knn query, distances differ": (
            lambda r, w: capabilities.probe_vector_search(r).describe(),
            {"reader": [("AS distance", [[(i, d + 2e-5) for i, d in knn5]])]},
        ),
        "knn query, too few rows": (
            lambda r, w: capabilities.probe_vector_search(r).describe(),
            {"reader": [("AS distance", [knn5[:4]])]},
        ),
        "tiflash replica requested": (
            lambda r, w: capabilities.set_tiflash_replica(w, "dpl_probe_vectors"),
            {},
        ),
        "tiflash replica, zero replicas": (
            lambda r, w: capabilities.set_tiflash_replica(w, "dpl_probe_vectors"),
            {"writer": [("REPLICA_COUNT", [[(0,)]])]},
        ),
        "tiflash replica present": (
            lambda r, w: capabilities.set_tiflash_replica(w, "dpl_probe_vectors"),
            {"writer": [("REPLICA_COUNT", [[(Decimal("2"),)]])]},
        ),
        "tiflash available": (
            lambda r, w: capabilities.tiflash_available(r, "dpl_probe_vectors", 0.0),
            {"reader": [("AVAILABLE", [[(1, 1.0)]])]},
        ),
        "tiflash available after polling": (
            lambda r, w: capabilities.tiflash_available(r, "dpl_probe_vectors", 30.0),
            {"reader": [("AVAILABLE", [[], [(0, 0.0)], [(1, "0.5")], [(1, "1")]])]},
        ),
        "tiflash not available in time": (
            lambda r, w: capabilities.tiflash_available(r, "dpl_probe_vectors", 12.0),
            {"reader": [("AVAILABLE", [[(1, 0.99)]])]},
        ),
        "explain": (
            lambda r, w: capabilities.explain(r, "SELECT 1"),
            {"reader": [("EXPLAIN", [tikv_plan])]},
        ),
        "explain with parameters": (
            lambda r, w: capabilities.explain(r, "SELECT %s", ("x",)),
            {"reader": [("EXPLAIN", [[("Projection_3", 1.0, "root", None, "x")]])]},
        ),
        "columnar": (
            lambda r, w: capabilities.probe_columnar(w, r, 60.0).describe(),
            {
                "reader": [
                    ("AVAILABLE", [[(0, 0.0)], [(1, 1.0)]]),
                    ("EXPLAIN", [tiflash_plan]),
                    ("READ_FROM_STORAGE", [[(64, 2016)]]),
                ]
            },
        ),
        "columnar, not available in time": (
            lambda r, w: capabilities.probe_columnar(w, r, 9.6).describe(),
            {
                "writer": [("REPLICA_COUNT", [[(1,)]])],
                "reader": [("AVAILABLE", [[(0, 0.0)]])],
            },
        ),
        "columnar, not read from TiFlash": (
            lambda r, w: capabilities.probe_columnar(w, r, 60.0).describe(),
            {"reader": [("AVAILABLE", [[(1, 1.0)]]), ("EXPLAIN", [tikv_plan])]},
        ),
        "columnar, count differs": (
            lambda r, w: capabilities.probe_columnar(w, r, 60.0).describe(),
            {
                "reader": [
                    ("AVAILABLE", [[(1, 1.0)]]),
                    ("EXPLAIN", [tiflash_plan]),
                    ("READ_FROM_STORAGE", [[(63, 1953)]]),
                ]
            },
        ),
        "hnsw index created": (
            lambda r, w: capabilities.probe_vector_index(w, r).describe(),
            {
                "writer": [("STATISTICS", [[("PRIMARY",)]])],
                "reader": [("EXPLAIN", [ann_plan]), ("AS distance", [knn9])],
            },
        ),
        "hnsw index exists": (
            lambda r, w: capabilities.probe_vector_index(w, r).describe(),
            {
                "writer": [("STATISTICS", [[("PRIMARY",), ("vidx_probe_cosine",)]])],
                "reader": [("EXPLAIN", [ann_plan]), ("AS distance", [knn9])],
            },
        ),
        "hnsw index unused": (
            lambda r, w: capabilities.probe_vector_index(w, r).describe(),
            {"reader": [("EXPLAIN", [tikv_plan])]},
        ),
        "hnsw index misses": (
            lambda r, w: capabilities.probe_vector_index(w, r).describe(),
            {"reader": [("EXPLAIN", [ann_plan]), ("AS distance", [knn5])]},
        ),
        "full text, written and indexed": (
            lambda r, w: capabilities.probe_full_text(w, r, 60.0).describe(),
            {"reader": [("fts_match_word", [[], [(0,), (2,), (5,)]])]},
        ),
        "full text, present": (
            lambda r, w: capabilities.probe_full_text(w, r, 60.0).describe(),
            {
                "writer": [("LIMIT 1", [[(1,)]]), ("STATISTICS", [[("PRIMARY",), ("ft_body",)]])],
                "reader": [("fts_match_word", [[(0,), (2,), (5,)]])],
            },
        ),
        "full text, matches differ": (
            lambda r, w: capabilities.probe_full_text(w, r, 12.0).describe(),
            {
                "writer": [("LIMIT 1", [[(1,)]]), ("STATISTICS", [[("ft_body",)]])],
                "reader": [("fts_match_word", [[(0,), (2,)]])],
            },
        ),
        "full text, index refused": (
            lambda r, w: capabilities.probe_full_text(w, r, 60.0).describe(),
            {"writer": [("FULLTEXT", [error("statement", "not supported", 1105)])]},
        ),
    }
    report: dict[str, Any] = {
        name: _probe(modules, run, **answers) for name, (run, answers) in probes.items()
    }

    # discover(), and the reports it describes.
    reader: Answers = [
        ("server_version", [TIDB_VERSION]),
        ("6 * 7", [[(42, DATABASE)]]),
        ("JSON_UNQUOTE", [[("gdp", "7.5", 1, 0)]]),
        ("VEC_DIMS", [[functions]]),
        (vectors, [stored]),
        ("EXPLAIN SELECT /*+", [tiflash_plan]),
        ("EXPLAIN SELECT `id`", [ann_plan]),
        ("AS distance", [knn5, knn9]),
        ("fts_match_word", [[], [(0,), (2,), (5,)]]),
        ("AVAILABLE", [[(0, 0.0)], [(1, 1.0)]]),
        ("READ_FROM_STORAGE", [[(64, 2016)]]),
    ]
    writer: Answers = [
        (events, [1, 1, duplicate]),
        (count_events, [[(0,)], [(2,)]]),
        ("`dpl_probe_documents`", [[(1,)]]),
        ("SELECT 1 FROM `dpl_probe_texts`", [[]]),
        ("REPLICA_COUNT", [[]]),
        ("STATISTICS", [[("PRIMARY",)]]),
    ]
    raw: Answers = [("CREATE TABLE", [refused])]
    everyone = {"reader": reader, "writer": writer, "raw": raw}
    runs: dict[str, tuple[dict[str, Any], dict[str, Answers]]] = {
        "reader only": ({"with_writer": False}, everyone),
        "reader only, TiFlash asked": ({"with_writer": False, "tiflash": True}, everyone),
        "reader and writer": ({}, everyone),
        "reader, writer and TiFlash": ({"tiflash": True, "wait_seconds": 30.0}, everyone),
        "the probe tables cannot be created": (
            {"tiflash": True},
            {
                "reader": reader,
                "writer": [("CREATE TABLE IF NOT EXISTS `dpl_probe_documents`", [refused])],
                "raw": raw,
            },
        ),
        "TiFlash unavailable": (
            {"tiflash": True, "wait_seconds": 4.0},
            {"reader": [("AVAILABLE", [[(0, 0.0)]]), *reader], "writer": writer, "raw": raw},
        ),
        "everything fails": (
            {"tiflash": True},
            {"reader": [("", [lost])], "writer": [("", [refused])], "raw": [("", [lost])]},
        ),
    }
    provider = tidb_provider(modules.model)
    capability, evidence = modules.model.Capability, modules.model.Evidence
    verified = {
        item: evidence.VERIFIED
        for item in provider.capabilities
        if item is not capability.VECTOR_INDEX
    }
    deployed = replace(
        provider,
        capabilities={
            **verified,
            capability.DISTRIBUTED_TRANSACTIONS: evidence.DOCUMENTED,
            capability.FULL_TEXT_SEARCH: evidence.UNSUPPORTED,
        },
        status=modules.model.ProviderStatus.OPERATIONAL,
    )
    registries: dict[str, dict[str, Any]] = {
        "documented profile": {"tidb-starter": provider},
        "deployment's evidence": {"tidb-starter": deployed},
        "nothing registered": {},
        "another provider only": {"example-other": replace(provider, provider_id="example-other")},
    }
    full: Any = None
    for name, (options, answers) in runs.items():
        calls, found = _discover(modules, answers, **options)
        register(registries["documented profile"])
        report[f"discover: {name}"] = {"calls": calls, "report": _described(found.describe)}
        full = found if name == "reader, writer and TiFlash" else full
    for label, registered in registries.items():
        register(registered)
        report[f"full report, {label}"] = _described(full.describe)
    probe_result = capabilities.ProbeResult
    constructed = capabilities.CapabilityReport(
        (
            probe_result(capability.VECTOR_INDEX, "hnsw-index", "verified", "ok"),
            probe_result(capability.FULL_TEXT_SEARCH, "fulltext-index", "failed", "x", 1105),
            probe_result(capability.FULL_TEXT_SEARCH, "other", "verified", "ok"),
            probe_result(capability.DOCUMENT_STORE, "example", "skipped", "not run", None, 0.05),
            probe_result(capability.CHANGE_STREAMS, "example", "verified", "ok", None, 12.3456),
        )
    )
    report["constructed report, observed"] = {
        item.value: constructed.observed(item) for item in capability
    }
    for label, registered in registries.items():
        register(registered)
        report[f"constructed report, {label}"] = _described(constructed.describe)
    register({})
    report["module"] = [
        repr(
            (
                capabilities.EVENTS,
                capabilities.DOCUMENTS,
                capabilities.VECTORS,
                capabilities.TEXTS,
                capabilities.DIMENSIONS,
                capabilities.VECTOR_COUNT,
                capabilities.VECTOR_INDEX,
            )
        ),
        repr(capabilities._TEXTS),
        repr(capabilities.ProbeMismatch.__mro__[1].__name__),
    ]
    return report


# Quota: the queries and the measurements built from their answers.


def tidb_quota(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """``measure`` against a recording client: every query, then every measurement."""
    error = modules.client.MySQLError
    tables, replicas, sessions = "information_schema.TABLES WHERE", "TIFLASH_REPLICA r", "PROCESS"
    cases: dict[str, Answers] = {
        "every figure": [
            (tables, [[(Decimal("1048576"),)]]),
            (replicas, [[(Decimal("2097152"),)]]),
            (sessions, [[(3,)]]),
        ],
        "no TiFlash privilege": [
            (tables, [[(12_345,)]]),
            (replicas, [error("query", "permission denied", 1142)]),
            (sessions, [[(1,)]]),
        ],
        "nothing measurable": [
            (tables, [error("query", "the connection was lost", 2013)]),
            (replicas, [error("query", "the server rejected the request", 1105)]),
            (sessions, [error("query", "timed out")]),
        ],
        "values the client cannot convert": [
            (tables, [[(None,)]]),
            (replicas, [[("12.5",)]]),
            (sessions, [[(True,)]]),
        ],
        "digit strings and zero": [
            (tables, [[("0",)]]),
            (replicas, [[(Decimal("0"),)]]),
            (sessions, [[("7",)]]),
        ],
    }
    report: dict[str, Any] = {}
    for name, answers in cases.items():
        log = _Log()
        client = _Client(log, "client", answers)
        measured = _described(partial(modules.quota.measure, client, clock=partial(str, CLOCK)))
        shown = [measured] if isinstance(measured, str) else [repr(item) for item in measured]
        report[name] = [*log.log, *shown]
    report["module"] = [repr(modules.quota._SYSTEM)]
    return report


TIDB_SCENARIOS: dict[str, Callable[[Any, Path, Callable[[Any], None]], dict[str, Any]]] = {
    "vector": tidb_vector,
    "identities": tidb_identities,
    "capabilities": tidb_capabilities,
    "quota": tidb_quota,
}


# Frozen from the lab: TIDB_SCENARIOS at SOURCE_COMMIT.
TIDB_FROZEN: dict[str, dict[str, Any]] = {
    "vector": {
        "vector_literal": [
            "[0.5, -0.25, 1.0, 0.0] returned '[0.5,-0.25,1.0,0.0]'",
            "(1, -2, 3) returned '[1.0,-2.0,3.0]'",
            (
                "[0.1, 0.3333333333333333, 0.6666666666666666] returned "
                "'[0.1,0.3333333333333333,0.6666666666666666]'"
            ),
            "[1e-45, 5e-324, -0.0] returned '[1e-45,5e-324,-0.0]'",
            (
                "[3.4028234663852886e+38, 1e+300, -1e-300] returned "
                "'[3.4028234663852886e+38,1e+300,-1e-300]'"
            ),
            (
                "[16777217.0, 123456789.0, 1e-07, 1e+16] returned "
                "'[16777217.0,123456789.0,1e-07,1e+16]'"
            ),
            (
                "<81915 characters, sha256 "
                "8a57a02a8548fc6f1959c93633978d391c9bced3e5eb02b41a28b8d80d4db406> returned "
                "<65535 characters, sha256 "
                "fd716fb8b06517f79361b28728ad990867ede329d3c88863887cf04ac6e43ca6>"
            ),
            "[] raised ValueError: A vector needs 1 to 16383 dimensions.",
            (
                "<81920 characters, sha256 "
                "42133ea74eb94827db72b56175eb89573c842a4aa0af57a629dcaa16159e173e> raised "
                "ValueError: A vector needs 1 to 16383 dimensions."
            ),
            "[True] raised ValueError: Vector components must be numbers.",
            "['1'] raised ValueError: Vector components must be numbers.",
            "[None] raised ValueError: Vector components must be numbers.",
            "[nan] raised ValueError: Vector components must be finite.",
            "[-inf] raised ValueError: Vector components must be finite.",
            "'12' raised ValueError: Vector components must be numbers.",
        ],
        "parse_vector": [
            "'[0.5,-0.25,1.0,0.0]' returned (0.5, -0.25, 1.0, 0.0)",
            "'  [ 1 , 2.5e-1 ,-.5, +2. ]  ' returned (1.0, 0.25, -0.5, 2.0)",
            "b'[1, 2.5e-1]' returned (1.0, 0.25)",
            "'[]' returned ()",
            "'[ ]' returned ()",
            "'[0.33300781,1E3,-0E-0]' returned (0.33300781, 1000.0, -0.0)",
            "'[1e999]' raised ValueError: Vector components must be finite.",
            "'[1,,2]' raised ValueError: Not a vector literal.",
            "'1,2' raised ValueError: Not a vector literal.",
            "'[a]' raised ValueError: Not a vector literal.",
            "'[1] ; DROP' raised ValueError: Not a vector literal.",
            "'[nan]' raised ValueError: Not a vector literal.",
            "'[1,2' raised ValueError: Not a vector literal.",
            "'[0x10]' raised ValueError: Not a vector literal.",
            (
                "b'\\xff' raised UnicodeDecodeError: 'ascii' codec can't decode byte 0xff in "
                "position 0: ordinal not in range(128)"
            ),
            "7 raised ValueError: Not a vector literal.",
            "None raised ValueError: Not a vector literal.",
            "[1.0] raised ValueError: Not a vector literal.",
        ],
        "float32": [
            "[0.33300781] returned [(0.3330078125, '0x1.5500000000000p-2')]",
            (
                "[0.1, 0.3333333333333333, -0.6666666666666666] returned "
                "[(0.10000000149011612, '0x1.99999a0000000p-4'), (0.3333333432674408, "
                "'0x1.5555560000000p-2'), (-0.6666666865348816, '-0x1.5555560000000p-1')]"
            ),
            (
                "[16777217.0, 1e-46, 1e-40, -0.0] returned [(16777216.0, "
                "'0x1.0000000000000p+24'), (0.0, '0x0.0p+0'), (9.99994610111476e-41, "
                "'0x1.16c2000000000p-133'), (-0.0, '-0x0.0p+0')]"
            ),
            (
                "[3.4028234663852886e+38] returned [(3.4028234663852886e+38, "
                "'0x1.fffffe0000000p+127')]"
            ),
            "[1e+39] raised OverflowError: float too large to pack with f format",
            (
                "[0.3330078125, -1.0, 1.0] returned [(0.3330078125, '0x1.5500000000000p-2'), "
                "(-1.0, '-0x1.0000000000000p+0'), (1.0, '0x1.0000000000000p+0')]"
            ),
            "[inf] raised ValueError: Vector components must be finite.",
            "[] raised ValueError: A vector needs 1 to 16383 dimensions.",
        ],
        "column_type": [
            "1 returned 'VECTOR(1)'",
            "8 returned 'VECTOR(8)'",
            "16383 returned 'VECTOR(16383)'",
            "0 raised ValueError: Dimensions must be 1 to 16383.",
            "16384 raised ValueError: Dimensions must be 1 to 16383.",
            "True raised ValueError: Dimensions must be 1 to 16383.",
            "8.0 raised ValueError: Dimensions must be 1 to 16383.",
            "'8' raised ValueError: Dimensions must be 1 to 16383.",
        ],
        "distance_sql": [
            "('cosine', 'embedding') returned 'VEC_COSINE_DISTANCE(`embedding`, %s)'",
            "('l2', 'embedding') returned 'VEC_L2_DISTANCE(`embedding`, %s)'",
            "('cosine', '_x9') returned 'VEC_COSINE_DISTANCE(`_x9`, %s)'",
            "('dot', 'embedding') raised KeyError: 'dot'",
            "('cosine', 'bad name') raised ValueError: Invalid SQL identifier.",
            (
                "('l2', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa') "
                "raised ValueError: Invalid SQL identifier."
            ),
            "('cosine', '') raised ValueError: Invalid SQL identifier.",
        ],
        "knn_sql": [
            (
                "('dpl_probe_vectors', 'id', 'embedding', 'cosine', 5) returned 'SELECT `id`, "
                "VEC_COSINE_DISTANCE(`embedding`, %s) AS distance FROM `dpl_probe_vectors` "
                "ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT 5'"
            ),
            (
                "('t', 'pk', 'e', 'l2', 1) returned 'SELECT `pk`, VEC_L2_DISTANCE(`e`, %s) AS "
                "distance FROM `t` ORDER BY VEC_L2_DISTANCE(`e`, %s) LIMIT 1'"
            ),
            (
                "('t', 'pk', 'e', 'l2', 1000) returned 'SELECT `pk`, VEC_L2_DISTANCE(`e`, %s) "
                "AS distance FROM `t` ORDER BY VEC_L2_DISTANCE(`e`, %s) LIMIT 1000'"
            ),
            "('t', 'pk', 'e', 'l2', 0) raised ValueError: k must be 1 to 1000.",
            "('t', 'pk', 'e', 'l2', 1001) raised ValueError: k must be 1 to 1000.",
            "('t', 'pk', 'e', 'l2', True) raised ValueError: k must be 1 to 1000.",
            "('t', 'pk', 'e', 'l2', 5.0) raised ValueError: k must be 1 to 1000.",
            "('t', 'pk', 'e', 'l2', '5') raised ValueError: k must be 1 to 1000.",
            (
                "('t; DROP', 'id', 'embedding', 'cosine', 5) raised ValueError: Invalid SQL "
                "identifier."
            ),
            "('t', 'id;', 'embedding', 'cosine', 5) raised ValueError: Invalid SQL identifier.",
            "('t', 'id', 'embedding', 'dot', 5) raised KeyError: 'dot'",
        ],
        "index_sql": [
            (
                "('dpl_probe_vectors', 'vidx_probe_cosine', 'embedding', 'cosine') returned "
                "'ALTER TABLE `dpl_probe_vectors` ADD VECTOR INDEX `vidx_probe_cosine` "
                "((VEC_COSINE_DISTANCE(`embedding`))) USING HNSW'"
            ),
            (
                "('t', 'vidx', 'embedding', 'l2') returned 'ALTER TABLE `t` ADD VECTOR INDEX "
                "`vidx` ((VEC_L2_DISTANCE(`embedding`))) USING HNSW'"
            ),
            "('t', 'bad index', 'embedding', 'cosine') raised ValueError: Invalid SQL identifier.",
            "('t', 'vidx', 'embedding', 'dot') raised KeyError: 'dot'",
        ],
        "module": [
            (
                "['MAX_DIMENSIONS', 'Distance', 'Vector', 'column_type', 'cosine_distance', "
                "'distance', 'distance_sql', 'float32', 'index_sql', 'knn_sql', 'l2_distance', "
                "'nearest', 'parse_vector', 'synthetic_vectors', 'vector_literal']"
            ),
            "16383",
            "[(0.515625, 0.0556640625, -0.98828125), (-0.119140625, -0.2900390625, 0.8974609375)]",
        ],
    },
    "identities": {
        "plan, create, rerun and plan again": [
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='create', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='create', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'create', 'privileges': "
                "['SELECT']}]"
            ),
            ".env.tidb: absent",
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_reader', '<generated password 2: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"GRANT SELECT ON `example_db`.* TO %s@'%%'\", "
                "('examplepfx.dpl_reader',))"
            ),
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='create', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='create', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'create', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 "
                "others>\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=<gener"
                "ated password 2: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='unchanged', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='unchanged', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': "
                "'unchanged', 'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, "
                "{'role': 'reader', 'user': '***.dpl_reader', 'action': 'unchanged', "
                "'privileges': ['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 "
                "others>\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=<gener"
                "ated password 2: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='unchanged', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='unchanged', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': "
                "'unchanged', 'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, "
                "{'role': 'reader', 'user': '***.dpl_reader', 'action': 'unchanged', "
                "'privileges': ['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 "
                "others>\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=<gener"
                "ated password 2: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
        ],
        "users exist without stored passwords": [
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "raised ProvisioningError: The writer user exists but TIDB_WRITER_PASSWORD is "
                "not in .env.tidb; rerun with --rotate writer to set a new password."
            ),
            ".env.tidb: absent",
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "raised ProvisioningError: The writer user exists but TIDB_WRITER_PASSWORD is "
                "not in .env.tidb; rerun with --rotate writer to set a new password."
            ),
            ".env.tidb: absent",
        ],
        "rotate the writer whose password is not stored": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"ALTER USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "raised ProvisioningError: The reader user exists but TIDB_READER_PASSWORD is "
                "not in .env.tidb; rerun with --rotate reader to set a new password."
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
        ],
        "rotate both stored passwords": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"ALTER USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"ALTER USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_reader', '<generated password 2: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='rotate', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='rotate', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'rotate', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'rotate', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 "
                "others>\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=<gener"
                "ated password 2: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
        ],
        "plan a rotation": [
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='unchanged', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='rotate', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': "
                "'unchanged', 'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, "
                "{'role': 'reader', 'user': '***.dpl_reader', 'action': 'rotate', "
                "'privileges': ['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
        ],
        "missing privileges are granted": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"GRANT SELECT ON `example_db`.* TO %s@'%%'\", "
                "('examplepfx.dpl_reader',))"
            ),
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='granted', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='granted', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'granted', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'granted', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='unchanged', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='unchanged', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': "
                "'unchanged', 'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, "
                "{'role': 'reader', 'user': '***.dpl_reader', 'action': 'unchanged', "
                "'privileges': ['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
        ],
        "some privileges are missing": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"GRANT CREATE, ALTER, INDEX ON `example_db`.* TO %s@'%%'\", "
                "('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='granted', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='unchanged', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'granted', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'unchanged', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
        ],
        "extra privileges are refused": [
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='unchanged', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='unchanged', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': "
                "'unchanged', 'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, "
                "{'role': 'reader', 'user': '***.dpl_reader', 'action': 'unchanged', "
                "'privileges': ['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "raised ProvisioningError: The writer user holds extra privileges: DELETE.",
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
        ],
        "global privileges count": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            "raised ProvisioningError: The reader user holds extra privileges: UPDATE.",
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
        ],
        "grants on another database are ignored": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='granted', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='unchanged', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'granted', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'unchanged', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
        ],
        "the env file names another user": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "raised ProvisioningError: TIDB_WRITER_USER in .env.tidb names a different user.",
            ".env.tidb: 'TIDB_WRITER_USER=examplepfx.someone_else\\n'",
        ],
        "the env file names the user without a password": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_reader', '<generated password 2: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"GRANT SELECT ON `example_db`.* TO %s@'%%'\", "
                "('examplepfx.dpl_reader',))"
            ),
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='create', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='create', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'create', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: '# "
                "example\\nTIDB_HOST=gateway01.example-region-1.prod.aws.tidbcloud.com\\nTIDB_W"
                "RITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated password "
                "1: 32 characters; lower, upper, digit; 0 "
                "others>\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=<gener"
                "ated password 2: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
        ],
        "stored passwords are reused": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', 'example-writer-password'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_reader', 'example-reader-password'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"GRANT SELECT ON `example_db`.* TO %s@'%%'\", "
                "('examplepfx.dpl_reader',))"
            ),
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='create', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='create', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'create', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=examp"
                "le-reader-password\\n'"
            ),
        ],
        "an empty user setting": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_reader', '<generated password 2: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"GRANT SELECT ON `example_db`.* TO %s@'%%'\", "
                "('examplepfx.dpl_reader',))"
            ),
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='create', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='create', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'create', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 "
                "others>\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=<gener"
                "ated password 2: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
        ],
        "a CRLF env file keeps its line endings": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_reader', '<generated password 2: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"GRANT SELECT ON `example_db`.* TO %s@'%%'\", "
                "('examplepfx.dpl_reader',))"
            ),
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='create', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='create', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'create', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: '# "
                "example\\r\\nTIDB_DATABASE=example_db\\r\\nTIDB_WRITER_USER=examplepfx.dpl_wri"
                "ter\\r\\nTIDB_WRITER_PASSWORD=<generated password 1: 32 characters; lower, "
                "upper, digit; 0 "
                "others>\\r\\nTIDB_READER_USER=examplepfx.dpl_reader\\r\\nTIDB_READER_PASSWORD="
                "<generated password 2: 32 characters; lower, upper, digit; 0 others>\\r\\n'"
            ),
        ],
        "a granted reader without a stored password": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "raised ProvisioningError: The reader user exists but TIDB_READER_PASSWORD is "
                "not in .env.tidb; rerun with --rotate reader to set a new password."
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=example-writer-"
                "password\\n'"
            ),
        ],
        "the password is stored before CREATE USER fails": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "raised MySQLError: statement failed: permission denied (MySQL error 1227).",
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
        ],
        "a failed GRANT after CREATE USER": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON `example_db`.* '
                "TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "raised MySQLError: statement failed: permission denied (MySQL error 1044).",
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
        ],
        "SHOW GRANTS fails for another reason": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            "raised MySQLError: query failed: the connection was lost (MySQL error 2013).",
            ".env.tidb: absent",
        ],
        "the database cannot be created": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `example_db`')",
            "raised MySQLError: statement failed: permission denied (MySQL error 1044).",
            ".env.tidb: absent",
        ],
        "not the administrator": [
            "raised ProvisioningError: Provisioning needs the administrator identity.",
            ".env.tidb: absent",
        ],
        "an administrator without a prefix": [
            "raised ProvisioningError: The administrator user has no TiDB Cloud prefix.",
            ".env.tidb: absent",
        ],
        "the longest prefix": [
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('Abcdefghij0123456789.dpl_writer',))",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('Abcdefghij0123456789.dpl_reader',))",
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='Abcdefghij0123456789.dpl_writer', action='create', "
                "privileges=('SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='Abcdefghij0123456789.dpl_reader', action='create', "
                "privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'create', 'privileges': "
                "['SELECT']}]"
            ),
            ".env.tidb: absent",
        ],
        "another database": [
            "admin.execute('CREATE DATABASE IF NOT EXISTS `other_example`')",
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_writer', '<generated password 1: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_writer',))",
            (
                'admin.execute("GRANT SELECT, INSERT, CREATE, ALTER, INDEX ON '
                "`other_example`.* TO %s@'%%'\", ('examplepfx.dpl_writer',))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"CREATE USER %s@'%%' IDENTIFIED BY %s\", "
                "('examplepfx.dpl_reader', '<generated password 2: 32 characters; lower, "
                "upper, digit; 0 others>'))"
            ),
            "admin.query(\"SHOW GRANTS FOR %s@'%%'\", ('examplepfx.dpl_reader',))",
            (
                "admin.execute(\"GRANT SELECT ON `other_example`.* TO %s@'%%'\", "
                "('examplepfx.dpl_reader',))"
            ),
            (
                "returned [IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='create', privileges=('SELECT', "
                "'INSERT', 'CREATE', 'ALTER', 'INDEX')), "
                "IdentityOutcome(role=<TidbRole.READER: 'reader'>, "
                "user='examplepfx.dpl_reader', action='create', privileges=('SELECT',))]"
            ),
            (
                "described [{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT', 'INSERT', 'CREATE', 'ALTER', 'INDEX']}, {'role': "
                "'reader', 'user': '***.dpl_reader', 'action': 'create', 'privileges': "
                "['SELECT']}]"
            ),
            (
                ".env.tidb: "
                "'TIDB_WRITER_USER=examplepfx.dpl_writer\\nTIDB_WRITER_PASSWORD=<generated "
                "password 1: 32 characters; lower, upper, digit; 0 "
                "others>\\nTIDB_READER_USER=examplepfx.dpl_reader\\nTIDB_READER_PASSWORD=<gener"
                "ated password 2: 32 characters; lower, upper, digit; 0 others>\\n'"
            ),
        ],
        "granted_privileges": [
            "[\"GRANT USAGE ON *.* TO 'u'@'%'\"] returned []",
            "[\"GRANT SELECT,INSERT ON `example_db`.* TO 'u'@'%'\"] returned ['INSERT', 'SELECT']",
            (
                "[\"GRANT select, insert ,Create ON example_db.* TO 'u'@'%'\"] returned "
                "['CREATE', 'INSERT', 'SELECT']"
            ),
            "[\"GRANT SELECT ON `other_db`.* TO 'u'@'%'\"] returned []",
            "[\"GRANT ALL PRIVILEGES ON *.* TO 'u'@'%'\"] returned ['ALL PRIVILEGES']",
            "[\"GRANT SELECT ON `example_db`.`t` TO 'u'@'%'\"] returned []",
            "[\"grant delete on `example_db`.* to 'u'@'%'\"] returned ['DELETE']",
            "[\"REVOKE SELECT ON `example_db`.* FROM 'u'@'%'\", 'not a grant', ''] returned []",
            "[\"GRANT 'role'@'%' TO 'u'@'%'\"] returned []",
            (
                "[\"GRANT USAGE ON *.* TO 'u'@'%'\", \"GRANT SELECT, INSERT, CREATE, ALTER, "
                "INDEX ON `example_db`.* TO 'u'@'%' WITH GRANT OPTION\", \"GRANT SELECT ON "
                "`example_db`.* TO 'u'@'%'\"] returned ['ALTER', 'CREATE', 'INDEX', 'INSERT', "
                "'SELECT']"
            ),
            "[] returned []",
        ],
        "module": [
            (
                "{<TidbRole.WRITER: 'writer'>: ('SELECT', 'INSERT', 'CREATE', 'ALTER', "
                "'INDEX'), <TidbRole.READER: 'reader'>: ('SELECT',)}"
            ),
            (
                "{<TidbRole.WRITER: 'writer'>: 'dpl_writer', <TidbRole.READER: 'reader'>: "
                "'dpl_reader'}"
            ),
            "GRANT (.+?) ON (\\S+) TO ",
            (
                "IdentityOutcome(role=<TidbRole.WRITER: 'writer'>, "
                "user='examplepfx.dpl_writer', action='create', privileges=('SELECT',))"
            ),
            (
                "{'role': 'writer', 'user': '***.dpl_writer', 'action': 'create', "
                "'privileges': ['SELECT']}"
            ),
            "{'role': 'reader', 'user': '***', 'action': 'unchanged', 'privileges': []}",
            "RuntimeError",
        ],
        "generate_password": [
            (
                "alphabets ['abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789']; "
                "32 draws; 32 characters; lower, upper, digit; 0 others"
            ),
            (
                "alphabets ['abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789']; "
                "64 draws; 32 characters; lower, upper, digit; 0 others"
            ),
            (
                "alphabets ['abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789']; "
                "64 draws; 32 characters; lower, upper, digit; 0 others"
            ),
            (
                "alphabets ['abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789']; "
                "64 draws; 32 characters; lower, upper, digit; 0 others"
            ),
            (
                "alphabets ['abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789']; "
                "3 draws; 3 characters; lower, upper, digit; 0 others"
            ),
            (
                "alphabets ['abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789']; "
                "62 draws; 62 characters; lower, upper, digit; 0 others"
            ),
            "32 characters; lower, upper, digit; 0 others",
            "5 characters; lower, upper, digit; 0 others",
        ],
    },
    "capabilities": {
        "relational": [
            "reader.server_version()",
            "reader.query('SELECT 6 * 7, DATABASE()')",
            (
                "returned {'capability': 'relational-sql', 'probe': 'select', 'status': "
                "'verified', 'detail': 'server 8.0.11-TiDB-v0.0.0-example', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "relational, Decimal": [
            "reader.server_version()",
            "reader.query('SELECT 6 * 7, DATABASE()')",
            (
                "returned {'capability': 'relational-sql', 'probe': 'select', 'status': "
                "'verified', 'detail': 'server 8.0.11-TiDB-v0.0.0-example', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "relational, not TiDB": [
            "reader.server_version()",
            (
                "returned {'capability': 'relational-sql', 'probe': 'select', 'status': "
                "'failed', 'detail': 'the server does not identify as TiDB', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "relational, wrong answer": [
            "reader.server_version()",
            "reader.query('SELECT 6 * 7, DATABASE()')",
            (
                "returned {'capability': 'relational-sql', 'probe': 'select', 'status': "
                "'failed', 'detail': 'arithmetic returned an unexpected value', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "relational, connection lost": [
            "reader.server_version()",
            (
                "returned {'capability': 'relational-sql', 'probe': 'select', 'status': "
                "'failed', 'detail': 'the connection was lost', 'error_code': 2013, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "json functions": [
            (
                "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                "{\"value\": 7.5}}', 'not json'))"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'json-functions', "
                "'status': 'verified', 'detail': 'JSON_EXTRACT, JSON_CONTAINS and JSON_VALID "
                "behave as documented', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "json functions, extraction differs": [
            (
                "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                "{\"value\": 7.5}}', 'not json'))"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'json-functions', "
                "'status': 'failed', 'detail': 'JSON_EXTRACT returned an unexpected value', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "json functions, number differs": [
            (
                "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                "{\"value\": 7.5}}', 'not json'))"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'json-functions', "
                "'status': 'failed', 'detail': 'JSON number extraction differs', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "json functions, predicates differ": [
            (
                "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                "{\"value\": 7.5}}', 'not json'))"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'json-functions', "
                "'status': 'failed', 'detail': 'JSON predicates differ', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "vector functions": [
            (
                "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, %s), "
                "VEC_DIMS(%s)', "
                "('[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769531"
                "25,-0.234375,0.650390625]', "
                "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.1201171875"
                ",-0.3232421875,-0.3369140625]', "
                "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.137695312"
                "5,-0.234375,0.650390625]', "
                "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.1201171875"
                ",-0.3232421875,-0.3369140625]', "
                "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.137695312"
                "5,-0.234375,0.650390625]'))"
            ),
            (
                "returned {'capability': 'vector-similarity', 'probe': 'vector-functions', "
                "'status': 'verified', 'detail': 'VEC_COSINE_DISTANCE and VEC_L2_DISTANCE "
                "match exact values within 1e-5', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector functions, cosine differs": [
            (
                "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, %s), "
                "VEC_DIMS(%s)', "
                "('[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769531"
                "25,-0.234375,0.650390625]', "
                "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.1201171875"
                ",-0.3232421875,-0.3369140625]', "
                "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.137695312"
                "5,-0.234375,0.650390625]', "
                "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.1201171875"
                ",-0.3232421875,-0.3369140625]', "
                "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.137695312"
                "5,-0.234375,0.650390625]'))"
            ),
            (
                "returned {'capability': 'vector-similarity', 'probe': 'vector-functions', "
                "'status': 'failed', 'detail': 'cosine distance differs from the exact value', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector functions, L2 differs": [
            (
                "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, %s), "
                "VEC_DIMS(%s)', "
                "('[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769531"
                "25,-0.234375,0.650390625]', "
                "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.1201171875"
                ",-0.3232421875,-0.3369140625]', "
                "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.137695312"
                "5,-0.234375,0.650390625]', "
                "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.1201171875"
                ",-0.3232421875,-0.3369140625]', "
                "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.137695312"
                "5,-0.234375,0.650390625]'))"
            ),
            (
                "returned {'capability': 'vector-similarity', 'probe': 'vector-functions', "
                "'status': 'failed', 'detail': 'L2 distance differs from the exact value', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector functions, dimensions differ": [
            (
                "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, %s), "
                "VEC_DIMS(%s)', "
                "('[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.13769531"
                "25,-0.234375,0.650390625]', "
                "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.1201171875"
                ",-0.3232421875,-0.3369140625]', "
                "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.137695312"
                "5,-0.234375,0.650390625]', "
                "'[0.8271484375,0.4638671875,0.279296875,0.7314453125,0.216796875,-0.1201171875"
                ",-0.3232421875,-0.3369140625]', "
                "'[0.03515625,0.21484375,-0.6337890625,-0.1162109375,-0.2626953125,-0.137695312"
                "5,-0.234375,0.650390625]'))"
            ),
            (
                "returned {'capability': 'vector-similarity', 'probe': 'vector-functions', "
                "'status': 'failed', 'detail': 'VEC_DIMS differs', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "read-only, refused 1142": [
            "reader.without_statement_check()",
            "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
            "raw.close()",
            (
                "returned {'capability': 'relational-sql', 'probe': 'reader-cannot-write', "
                "'status': 'verified', 'detail': 'the server refused a write by the reader "
                "(MySQL error 1142)', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "read-only, refused 1044": [
            "reader.without_statement_check()",
            "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
            "raw.close()",
            (
                "returned {'capability': 'relational-sql', 'probe': 'reader-cannot-write', "
                "'status': 'verified', 'detail': 'the server refused a write by the reader "
                "(MySQL error 1044)', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "read-only, refused 1227": [
            "reader.without_statement_check()",
            "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
            "raw.close()",
            (
                "returned {'capability': 'relational-sql', 'probe': 'reader-cannot-write', "
                "'status': 'verified', 'detail': 'the server refused a write by the reader "
                "(MySQL error 1227)', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "read-only, failed for another reason": [
            "reader.without_statement_check()",
            "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
            "raw.close()",
            (
                "returned {'capability': 'relational-sql', 'probe': 'reader-cannot-write', "
                "'status': 'failed', 'detail': 'the write failed for another reason', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "read-only, the write succeeded": [
            "reader.without_statement_check()",
            "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
            "raw.close()",
            (
                "returned {'capability': 'relational-sql', 'probe': 'reader-cannot-write', "
                "'status': 'failed', 'detail': 'the reader identity was able to create a "
                "table', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "probe tables": [
            (
                "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_events` (`run_id` "
                "CHAR(32) NOT NULL, `seq` INT NOT NULL, PRIMARY KEY (`run_id`, `seq`))')"
            ),
            (
                "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_documents` (`run_id` "
                "CHAR(32) NOT NULL, `id` INT NOT NULL, `doc` JSON NOT NULL, PRIMARY KEY "
                "(`run_id`, `id`))')"
            ),
            (
                "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_vectors` (`id` INT NOT "
                "NULL PRIMARY KEY, `embedding` VECTOR(8) NOT NULL)')"
            ),
            (
                "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_texts` (`id` INT NOT "
                "NULL PRIMARY KEY, `body` TEXT NOT NULL)')"
            ),
            "returned 'probe tables exist'",
        ],
        "transactions": [
            "writer.transaction()",
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1)])"
            ),
            "writer.transaction rolled back on _Rollback",
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "writer.insert_batches('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1), "
                "('0123456789abcdef0123456789abcdef', 2)])"
            ),
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            "writer.transaction()",
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 3)])"
            ),
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1)])"
            ),
            "writer.transaction rolled back on MySQLError",
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "returned {'capability': 'transactions', 'probe': 'rollback-commit-atomicity', "
                "'status': 'verified', 'detail': 'rollback, commit and all-or-nothing failure "
                "behave as documented', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "transactions, rolled-back insert visible": [
            "writer.transaction()",
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1)])"
            ),
            "writer.transaction rolled back on _Rollback",
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "returned {'capability': 'transactions', 'probe': 'rollback-commit-atomicity', "
                "'status': 'failed', 'detail': 'a rolled-back insert is visible', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "transactions, committed rows missing": [
            "writer.transaction()",
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1)])"
            ),
            "writer.transaction rolled back on _Rollback",
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "writer.insert_batches('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1), "
                "('0123456789abcdef0123456789abcdef', 2)])"
            ),
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "returned {'capability': 'transactions', 'probe': 'rollback-commit-atomicity', "
                "'status': 'failed', 'detail': 'committed rows are missing', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "transactions, duplicate failed for another reason": [
            "writer.transaction()",
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1)])"
            ),
            "writer.transaction rolled back on _Rollback",
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "writer.insert_batches('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1), "
                "('0123456789abcdef0123456789abcdef', 2)])"
            ),
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            "writer.transaction()",
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 3)])"
            ),
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1)])"
            ),
            "writer.transaction rolled back on MySQLError",
            (
                "returned {'capability': 'transactions', 'probe': 'rollback-commit-atomicity', "
                "'status': 'failed', 'detail': 'the duplicate failed for another reason', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "transactions, partial write": [
            "writer.transaction()",
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1)])"
            ),
            "writer.transaction rolled back on _Rollback",
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "writer.insert_batches('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1), "
                "('0123456789abcdef0123456789abcdef', 2)])"
            ),
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            "writer.transaction()",
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 3)])"
            ),
            (
                "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                "[('0123456789abcdef0123456789abcdef', 1)])"
            ),
            "writer.transaction committed",
            (
                "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = %s', "
                "('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "returned {'capability': 'transactions', 'probe': 'rollback-commit-atomicity', "
                "'status': 'failed', 'detail': 'a failed transaction left a partial write', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "json column": [
            (
                "writer.insert_batches('dpl_probe_documents', ('run_id', 'id', 'doc'), "
                '[(\'0123456789abcdef0123456789abcdef\', 1, \'{"kind": "gdp", "year": 2020, '
                '"tags": ["a", "b"]}\'), (\'0123456789abcdef0123456789abcdef\', 2, '
                '\'{"kind": "population", "year": 2021, "tags": ["b"]}\'), '
                '(\'0123456789abcdef0123456789abcdef\', 3, \'{"kind": "gdp", "year": 2022, '
                '"tags": []}\')])'
            ),
            (
                "writer.query('SELECT `id` FROM `dpl_probe_documents` WHERE `run_id` = %s AND "
                "`doc`->>\\'$.kind\\' = \\'gdp\\' AND JSON_CONTAINS(`doc`->\\'$.tags\\', "
                "\\'\"a\"\\') ORDER BY `id`', ('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'json-column', 'status': "
                "'verified', 'detail': 'JSON column storage, ->> paths and JSON_CONTAINS "
                "filters behave as documented', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "json column, filter differs": [
            (
                "writer.insert_batches('dpl_probe_documents', ('run_id', 'id', 'doc'), "
                '[(\'0123456789abcdef0123456789abcdef\', 1, \'{"kind": "gdp", "year": 2020, '
                '"tags": ["a", "b"]}\'), (\'0123456789abcdef0123456789abcdef\', 2, '
                '\'{"kind": "population", "year": 2021, "tags": ["b"]}\'), '
                '(\'0123456789abcdef0123456789abcdef\', 3, \'{"kind": "gdp", "year": 2022, '
                '"tags": []}\')])'
            ),
            (
                "writer.query('SELECT `id` FROM `dpl_probe_documents` WHERE `run_id` = %s AND "
                "`doc`->>\\'$.kind\\' = \\'gdp\\' AND JSON_CONTAINS(`doc`->\\'$.tags\\', "
                "\\'\"a\"\\') ORDER BY `id`', ('0123456789abcdef0123456789abcdef',))"
            ),
            (
                "returned {'capability': 'json-documents', 'probe': 'json-column', 'status': "
                "'failed', 'detail': 'JSON path filtering differs', 'error_code': None, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "vector column, written once": [
            "writer.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
            (
                "writer.insert_batches('dpl_probe_vectors', ('id', 'embedding'), <7102 "
                "characters, sha256 "
                "415ff4cede305666f3ecdfae218a5b57cd65f06e549da8b93b7af9b00b85e0e7>)"
            ),
            "reader.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
            (
                "returned {'capability': 'vector-storage', 'probe': 'vector-column', 'status': "
                "'verified', 'detail': '64 8-dimensional vectors round-trip exactly', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector column, already written, bytes": [
            "writer.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
            "reader.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
            (
                "returned {'capability': 'vector-storage', 'probe': 'vector-column', 'status': "
                "'verified', 'detail': '64 8-dimensional vectors round-trip exactly', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector column, a vector differs": [
            "writer.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
            "reader.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
            (
                "returned {'capability': 'vector-storage', 'probe': 'vector-column', 'status': "
                "'failed', 'detail': 'stored vectors differ from the synthetic source', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "vector column, not a vector": [
            "writer.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
            "reader.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
            "raised ValueError: Not a vector literal.",
        ],
        "knn query": [
            (
                "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS distance "
                "FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT "
                "5', "
                "('[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.470703125,0"
                ".462890625,-0.4482421875]', "
                "'[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.470703125,0."
                "462890625,-0.4482421875]'))"
            ),
            (
                "returned {'capability': 'vector-similarity', 'probe': 'knn-query', 'status': "
                "'verified', 'detail': 'exact k-NN (k=5) by cosine distance matches a "
                "brute-force ranking', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "knn query, not its own nearest": [
            (
                "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS distance "
                "FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT "
                "5', "
                "('[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.470703125,0"
                ".462890625,-0.4482421875]', "
                "'[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.470703125,0."
                "462890625,-0.4482421875]'))"
            ),
            (
                "returned {'capability': 'vector-similarity', 'probe': 'knn-query', 'status': "
                "'failed', 'detail': 'the query vector is not its own nearest', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "knn query, distances differ": [
            (
                "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS distance "
                "FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT "
                "5', "
                "('[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.470703125,0"
                ".462890625,-0.4482421875]', "
                "'[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.470703125,0."
                "462890625,-0.4482421875]'))"
            ),
            (
                "returned {'capability': 'vector-similarity', 'probe': 'knn-query', 'status': "
                "'failed', 'detail': 'k-NN distances differ from the exact ranking', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "knn query, too few rows": [
            (
                "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS distance "
                "FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT "
                "5', "
                "('[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.470703125,0"
                ".462890625,-0.4482421875]', "
                "'[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.470703125,0."
                "462890625,-0.4482421875]'))"
            ),
            "raised ValueError: zip() argument 2 is longer than argument 1",
        ],
        "tiflash replica requested": [
            (
                "writer.query('SELECT REPLICA_COUNT FROM information_schema.TIFLASH_REPLICA "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "writer.execute('ALTER TABLE `dpl_probe_vectors` SET TIFLASH REPLICA 1')",
            "returned None",
        ],
        "tiflash replica, zero replicas": [
            (
                "writer.query('SELECT REPLICA_COUNT FROM information_schema.TIFLASH_REPLICA "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "writer.execute('ALTER TABLE `dpl_probe_vectors` SET TIFLASH REPLICA 1')",
            "returned None",
        ],
        "tiflash replica present": [
            (
                "writer.query('SELECT REPLICA_COUNT FROM information_schema.TIFLASH_REPLICA "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "returned None",
        ],
        "tiflash available": [
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "returned True",
        ],
        "tiflash available after polling": [
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "returned True",
        ],
        "tiflash not available in time": [
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "returned False",
        ],
        "explain": [
            "reader.query('EXPLAIN SELECT 1', None)",
            "returned 'TableFullScan_8 64.00 cop[tikv] table:dpl_probe_vectors '",
        ],
        "explain with parameters": [
            "reader.query('EXPLAIN SELECT %s', ('x',))",
            "returned 'Projection_3 1.0 root None x'",
        ],
        "columnar": [
            (
                "writer.query('SELECT REPLICA_COUNT FROM information_schema.TIFLASH_REPLICA "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "writer.execute('ALTER TABLE `dpl_probe_vectors` SET TIFLASH REPLICA 1')",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "reader.query('EXPLAIN SELECT /*+ "
                "READ_FROM_STORAGE(TIFLASH[dpl_probe_vectors]) */ COUNT(*), SUM(`id`) FROM "
                "`dpl_probe_vectors`', None)"
            ),
            (
                "reader.query('SELECT /*+ READ_FROM_STORAGE(TIFLASH[dpl_probe_vectors]) */ "
                "COUNT(*), SUM(`id`) FROM `dpl_probe_vectors`')"
            ),
            (
                "returned {'capability': 'columnar-analytics', 'probe': 'tiflash-replica', "
                "'status': 'verified', 'detail': 'a TiFlash replica became available and "
                "served a hinted aggregate', 'error_code': None, 'elapsed_ms': 5001.5}"
            ),
        ],
        "columnar, not available in time": [
            (
                "writer.query('SELECT REPLICA_COUNT FROM information_schema.TIFLASH_REPLICA "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "time.sleep(5)",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "returned {'capability': 'columnar-analytics', 'probe': 'tiflash-replica', "
                "'status': 'failed', 'detail': 'the TiFlash replica was not available within "
                "10 s', 'error_code': None, 'elapsed_ms': 10001.5}"
            ),
        ],
        "columnar, not read from TiFlash": [
            (
                "writer.query('SELECT REPLICA_COUNT FROM information_schema.TIFLASH_REPLICA "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "writer.execute('ALTER TABLE `dpl_probe_vectors` SET TIFLASH REPLICA 1')",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "reader.query('EXPLAIN SELECT /*+ "
                "READ_FROM_STORAGE(TIFLASH[dpl_probe_vectors]) */ COUNT(*), SUM(`id`) FROM "
                "`dpl_probe_vectors`', None)"
            ),
            (
                "returned {'capability': 'columnar-analytics', 'probe': 'tiflash-replica', "
                "'status': 'failed', 'detail': 'the plan does not read from TiFlash', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "columnar, count differs": [
            (
                "writer.query('SELECT REPLICA_COUNT FROM information_schema.TIFLASH_REPLICA "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            "writer.execute('ALTER TABLE `dpl_probe_vectors` SET TIFLASH REPLICA 1')",
            (
                "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                "TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "reader.query('EXPLAIN SELECT /*+ "
                "READ_FROM_STORAGE(TIFLASH[dpl_probe_vectors]) */ COUNT(*), SUM(`id`) FROM "
                "`dpl_probe_vectors`', None)"
            ),
            (
                "reader.query('SELECT /*+ READ_FROM_STORAGE(TIFLASH[dpl_probe_vectors]) */ "
                "COUNT(*), SUM(`id`) FROM `dpl_probe_vectors`')"
            ),
            (
                "returned {'capability': 'columnar-analytics', 'probe': 'tiflash-replica', "
                "'status': 'failed', 'detail': 'the TiFlash count differs', 'error_code': "
                "None, 'elapsed_ms': 1.5}"
            ),
        ],
        "hnsw index created": [
            (
                "writer.query('SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "writer.execute('ALTER TABLE `dpl_probe_vectors` ADD VECTOR INDEX "
                "`vidx_probe_cosine` ((VEC_COSINE_DISTANCE(`embedding`))) USING HNSW')"
            ),
            (
                "reader.query('EXPLAIN SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS "
                "distance FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, "
                "%s) LIMIT 5', "
                "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.1"
                "5625,0.0693359375]', "
                "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.15"
                "625,0.0693359375]'))"
            ),
            (
                "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS distance "
                "FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT "
                "5', "
                "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.1"
                "5625,0.0693359375]', "
                "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.15"
                "625,0.0693359375]'))"
            ),
            (
                "returned {'capability': 'vector-index', 'probe': 'hnsw-index', 'status': "
                "'verified', 'detail': 'an HNSW cosine index exists and the k-NN plan uses it "
                "(annIndex)', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "hnsw index exists": [
            (
                "writer.query('SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "reader.query('EXPLAIN SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS "
                "distance FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, "
                "%s) LIMIT 5', "
                "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.1"
                "5625,0.0693359375]', "
                "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.15"
                "625,0.0693359375]'))"
            ),
            (
                "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS distance "
                "FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT "
                "5', "
                "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.1"
                "5625,0.0693359375]', "
                "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.15"
                "625,0.0693359375]'))"
            ),
            (
                "returned {'capability': 'vector-index', 'probe': 'hnsw-index', 'status': "
                "'verified', 'detail': 'an HNSW cosine index exists and the k-NN plan uses it "
                "(annIndex)', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "hnsw index unused": [
            (
                "writer.query('SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "writer.execute('ALTER TABLE `dpl_probe_vectors` ADD VECTOR INDEX "
                "`vidx_probe_cosine` ((VEC_COSINE_DISTANCE(`embedding`))) USING HNSW')"
            ),
            (
                "reader.query('EXPLAIN SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS "
                "distance FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, "
                "%s) LIMIT 5', "
                "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.1"
                "5625,0.0693359375]', "
                "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.15"
                "625,0.0693359375]'))"
            ),
            (
                "returned {'capability': 'vector-index', 'probe': 'hnsw-index', 'status': "
                "'failed', 'detail': 'the k-NN plan does not use the vector index', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "hnsw index misses": [
            (
                "writer.query('SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_vectors',))"
            ),
            (
                "writer.execute('ALTER TABLE `dpl_probe_vectors` ADD VECTOR INDEX "
                "`vidx_probe_cosine` ((VEC_COSINE_DISTANCE(`embedding`))) USING HNSW')"
            ),
            (
                "reader.query('EXPLAIN SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS "
                "distance FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, "
                "%s) LIMIT 5', "
                "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.1"
                "5625,0.0693359375]', "
                "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.15"
                "625,0.0693359375]'))"
            ),
            (
                "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS distance "
                "FROM `dpl_probe_vectors` ORDER BY VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT "
                "5', "
                "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.1"
                "5625,0.0693359375]', "
                "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-0.15"
                "625,0.0693359375]'))"
            ),
            (
                "returned {'capability': 'vector-index', 'probe': 'hnsw-index', 'status': "
                "'failed', 'detail': 'the indexed search missed the exact match', "
                "'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "full text, written and indexed": [
            "writer.query('SELECT 1 FROM `dpl_probe_texts` LIMIT 1')",
            (
                "writer.insert_batches('dpl_probe_texts', ('id', 'body'), [(0, 'alpha harbour "
                "gross domestic product'), (1, 'bravo population census estimate'), (2, "
                "'charlie harbour freight tonnage'), (3, 'delta wage median weekly pay'), (4, "
                "'echo gross value added industry'), (5, 'foxtrot harbour passenger "
                "arrivals'), (6, 'golf population ageing ratio'), (7, 'hotel inflation "
                "consumer prices')])"
            ),
            (
                "writer.query('SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_texts',))"
            ),
            (
                "writer.execute('ALTER TABLE `dpl_probe_texts` ADD FULLTEXT INDEX `ft_body` "
                "(`body`) WITH PARSER STANDARD ADD_COLUMNAR_REPLICA_ON_DEMAND')"
            ),
            (
                'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                "fts_match_word('harbour', `body`) ORDER BY `id`\")"
            ),
            "time.sleep(5)",
            (
                'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                "fts_match_word('harbour', `body`) ORDER BY `id`\")"
            ),
            (
                "returned {'capability': 'full-text-search', 'probe': 'fulltext-index', "
                "'status': 'verified', 'detail': 'a FULLTEXT index answered fts_match_word "
                "with the expected rows', 'error_code': None, 'elapsed_ms': 5001.5}"
            ),
        ],
        "full text, present": [
            "writer.query('SELECT 1 FROM `dpl_probe_texts` LIMIT 1')",
            (
                "writer.query('SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_texts',))"
            ),
            (
                'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                "fts_match_word('harbour', `body`) ORDER BY `id`\")"
            ),
            (
                "returned {'capability': 'full-text-search', 'probe': 'fulltext-index', "
                "'status': 'verified', 'detail': 'a FULLTEXT index answered fts_match_word "
                "with the expected rows', 'error_code': None, 'elapsed_ms': 1.5}"
            ),
        ],
        "full text, matches differ": [
            "writer.query('SELECT 1 FROM `dpl_probe_texts` LIMIT 1')",
            (
                "writer.query('SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_texts',))"
            ),
            (
                'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                "fts_match_word('harbour', `body`) ORDER BY `id`\")"
            ),
            "time.sleep(5)",
            (
                'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                "fts_match_word('harbour', `body`) ORDER BY `id`\")"
            ),
            "time.sleep(5)",
            (
                'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                "fts_match_word('harbour', `body`) ORDER BY `id`\")"
            ),
            "time.sleep(5)",
            (
                'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                "fts_match_word('harbour', `body`) ORDER BY `id`\")"
            ),
            (
                "returned {'capability': 'full-text-search', 'probe': 'fulltext-index', "
                "'status': 'failed', 'detail': 'full-text matches differ', 'error_code': None, "
                "'elapsed_ms': 15001.5}"
            ),
        ],
        "full text, index refused": [
            "writer.query('SELECT 1 FROM `dpl_probe_texts` LIMIT 1')",
            (
                "writer.insert_batches('dpl_probe_texts', ('id', 'body'), [(0, 'alpha harbour "
                "gross domestic product'), (1, 'bravo population census estimate'), (2, "
                "'charlie harbour freight tonnage'), (3, 'delta wage median weekly pay'), (4, "
                "'echo gross value added industry'), (5, 'foxtrot harbour passenger "
                "arrivals'), (6, 'golf population ageing ratio'), (7, 'hotel inflation "
                "consumer prices')])"
            ),
            (
                "writer.query('SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
                "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s', ('dpl_probe_texts',))"
            ),
            (
                "writer.execute('ALTER TABLE `dpl_probe_texts` ADD FULLTEXT INDEX `ft_body` "
                "(`body`) WITH PARSER STANDARD ADD_COLUMNAR_REPLICA_ON_DEMAND')"
            ),
            (
                "returned {'capability': 'full-text-search', 'probe': 'fulltext-index', "
                "'status': 'failed', 'detail': 'not supported', 'error_code': 1105, "
                "'elapsed_ms': 1.5}"
            ),
        ],
        "discover: reader only": {
            "calls": [
                "reader.server_version()",
                "reader.query('SELECT 6 * 7, DATABASE()')",
                "reader.without_statement_check()",
                "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
                "raw.close()",
                (
                    "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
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
                "returned 4",
            ],
            "report": {
                "provider": "tidb-starter",
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "distributed-transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-index": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "full-text-search": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "select",
                        "status": "verified",
                        "detail": "server 8.0.11-TiDB-v0.0.0-example",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "reader-cannot-write",
                        "status": "verified",
                        "detail": "the server refused a write by the reader (MySQL error 1142)",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-functions",
                        "status": "verified",
                        "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "vector-functions",
                        "status": "verified",
                        "detail": (
                            "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                ],
            },
        },
        "discover: reader only, TiFlash asked": {
            "calls": [
                "reader.server_version()",
                "reader.query('SELECT 6 * 7, DATABASE()')",
                "reader.without_statement_check()",
                "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
                "raw.close()",
                (
                    "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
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
                "returned 4",
            ],
            "report": {
                "provider": "tidb-starter",
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "distributed-transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-index": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "full-text-search": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "select",
                        "status": "verified",
                        "detail": "server 8.0.11-TiDB-v0.0.0-example",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "reader-cannot-write",
                        "status": "verified",
                        "detail": "the server refused a write by the reader (MySQL error 1142)",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-functions",
                        "status": "verified",
                        "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "vector-functions",
                        "status": "verified",
                        "detail": (
                            "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                ],
            },
        },
        "discover: reader and writer": {
            "calls": [
                "reader.server_version()",
                "reader.query('SELECT 6 * 7, DATABASE()')",
                "reader.without_statement_check()",
                "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
                "raw.close()",
                (
                    "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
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
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_events` (`run_id` "
                    "CHAR(32) NOT NULL, `seq` INT NOT NULL, PRIMARY KEY (`run_id`, `seq`))')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_documents` "
                    "(`run_id` CHAR(32) NOT NULL, `id` INT NOT NULL, `doc` JSON NOT NULL, "
                    "PRIMARY KEY (`run_id`, `id`))')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_vectors` (`id` INT "
                    "NOT NULL PRIMARY KEY, `embedding` VECTOR(8) NOT NULL)')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_texts` (`id` INT "
                    "NOT NULL PRIMARY KEY, `body` TEXT NOT NULL)')"
                ),
                "writer.transaction()",
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1)])"
                ),
                "writer.transaction rolled back on _Rollback",
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                (
                    "writer.insert_batches('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1), "
                    "('0123456789abcdef0123456789abcdef', 2)])"
                ),
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                "writer.transaction()",
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 3)])"
                ),
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1)])"
                ),
                "writer.transaction rolled back on MySQLError",
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                (
                    "writer.insert_batches('dpl_probe_documents', ('run_id', 'id', 'doc'), "
                    '[(\'0123456789abcdef0123456789abcdef\', 1, \'{"kind": "gdp", "year": '
                    '2020, "tags": ["a", "b"]}\'), (\'0123456789abcdef0123456789abcdef\', '
                    '2, \'{"kind": "population", "year": 2021, "tags": ["b"]}\'), '
                    '(\'0123456789abcdef0123456789abcdef\', 3, \'{"kind": "gdp", "year": '
                    '2022, "tags": []}\')])'
                ),
                (
                    "writer.query('SELECT `id` FROM `dpl_probe_documents` WHERE `run_id` = %s "
                    "AND `doc`->>\\'$.kind\\' = \\'gdp\\' AND "
                    "JSON_CONTAINS(`doc`->\\'$.tags\\', \\'\"a\"\\') ORDER BY `id`', "
                    "('0123456789abcdef0123456789abcdef',))"
                ),
                "writer.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
                (
                    "writer.insert_batches('dpl_probe_vectors', ('id', 'embedding'), <7102 "
                    "characters, sha256 "
                    "415ff4cede305666f3ecdfae218a5b57cd65f06e549da8b93b7af9b00b85e0e7>)"
                ),
                "reader.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
                (
                    "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS "
                    "distance FROM `dpl_probe_vectors` ORDER BY "
                    "VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT 5', "
                    "('[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.4707031"
                    "25,0.462890625,-0.4482421875]', "
                    "'[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.47070312"
                    "5,0.462890625,-0.4482421875]'))"
                ),
                "writer.query('SELECT 1 FROM `dpl_probe_texts` LIMIT 1')",
                (
                    "writer.insert_batches('dpl_probe_texts', ('id', 'body'), [(0, 'alpha "
                    "harbour gross domestic product'), (1, 'bravo population census "
                    "estimate'), (2, 'charlie harbour freight tonnage'), (3, 'delta wage "
                    "median weekly pay'), (4, 'echo gross value added industry'), (5, 'foxtrot "
                    "harbour passenger arrivals'), (6, 'golf population ageing ratio'), (7, "
                    "'hotel inflation consumer prices')])"
                ),
                (
                    "writer.query('SELECT DISTINCT INDEX_NAME FROM "
                    "information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_texts',))"
                ),
                (
                    "writer.execute('ALTER TABLE `dpl_probe_texts` ADD FULLTEXT INDEX "
                    "`ft_body` (`body`) WITH PARSER STANDARD ADD_COLUMNAR_REPLICA_ON_DEMAND')"
                ),
                (
                    'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                    "fts_match_word('harbour', `body`) ORDER BY `id`\")"
                ),
                "time.sleep(5)",
                (
                    'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                    "fts_match_word('harbour', `body`) ORDER BY `id`\")"
                ),
                "returned 10",
            ],
            "report": {
                "provider": "tidb-starter",
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "distributed-transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-index": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "full-text-search": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "select",
                        "status": "verified",
                        "detail": "server 8.0.11-TiDB-v0.0.0-example",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "reader-cannot-write",
                        "status": "verified",
                        "detail": "the server refused a write by the reader (MySQL error 1142)",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-functions",
                        "status": "verified",
                        "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "vector-functions",
                        "status": "verified",
                        "detail": (
                            "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "probe-tables",
                        "status": "verified",
                        "detail": "probe tables exist",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "transactions",
                        "probe": "rollback-commit-atomicity",
                        "status": "verified",
                        "detail": (
                            "rollback, commit and all-or-nothing failure behave as documented"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-column",
                        "status": "verified",
                        "detail": (
                            "JSON column storage, ->> paths and JSON_CONTAINS filters behave "
                            "as documented"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "vector-column",
                        "status": "verified",
                        "detail": "64 8-dimensional vectors round-trip exactly",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "knn-query",
                        "status": "verified",
                        "detail": (
                            "exact k-NN (k=5) by cosine distance matches a brute-force ranking"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "fulltext-index",
                        "status": "verified",
                        "detail": "a FULLTEXT index answered fts_match_word with the expected rows",
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                ],
            },
        },
        "discover: reader, writer and TiFlash": {
            "calls": [
                "reader.server_version()",
                "reader.query('SELECT 6 * 7, DATABASE()')",
                "reader.without_statement_check()",
                "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
                "raw.close()",
                (
                    "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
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
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_events` (`run_id` "
                    "CHAR(32) NOT NULL, `seq` INT NOT NULL, PRIMARY KEY (`run_id`, `seq`))')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_documents` "
                    "(`run_id` CHAR(32) NOT NULL, `id` INT NOT NULL, `doc` JSON NOT NULL, "
                    "PRIMARY KEY (`run_id`, `id`))')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_vectors` (`id` INT "
                    "NOT NULL PRIMARY KEY, `embedding` VECTOR(8) NOT NULL)')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_texts` (`id` INT "
                    "NOT NULL PRIMARY KEY, `body` TEXT NOT NULL)')"
                ),
                "writer.transaction()",
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1)])"
                ),
                "writer.transaction rolled back on _Rollback",
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                (
                    "writer.insert_batches('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1), "
                    "('0123456789abcdef0123456789abcdef', 2)])"
                ),
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                "writer.transaction()",
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 3)])"
                ),
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1)])"
                ),
                "writer.transaction rolled back on MySQLError",
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                (
                    "writer.insert_batches('dpl_probe_documents', ('run_id', 'id', 'doc'), "
                    '[(\'0123456789abcdef0123456789abcdef\', 1, \'{"kind": "gdp", "year": '
                    '2020, "tags": ["a", "b"]}\'), (\'0123456789abcdef0123456789abcdef\', '
                    '2, \'{"kind": "population", "year": 2021, "tags": ["b"]}\'), '
                    '(\'0123456789abcdef0123456789abcdef\', 3, \'{"kind": "gdp", "year": '
                    '2022, "tags": []}\')])'
                ),
                (
                    "writer.query('SELECT `id` FROM `dpl_probe_documents` WHERE `run_id` = %s "
                    "AND `doc`->>\\'$.kind\\' = \\'gdp\\' AND "
                    "JSON_CONTAINS(`doc`->\\'$.tags\\', \\'\"a\"\\') ORDER BY `id`', "
                    "('0123456789abcdef0123456789abcdef',))"
                ),
                "writer.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
                (
                    "writer.insert_batches('dpl_probe_vectors', ('id', 'embedding'), <7102 "
                    "characters, sha256 "
                    "415ff4cede305666f3ecdfae218a5b57cd65f06e549da8b93b7af9b00b85e0e7>)"
                ),
                "reader.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
                (
                    "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS "
                    "distance FROM `dpl_probe_vectors` ORDER BY "
                    "VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT 5', "
                    "('[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.4707031"
                    "25,0.462890625,-0.4482421875]', "
                    "'[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.47070312"
                    "5,0.462890625,-0.4482421875]'))"
                ),
                "writer.query('SELECT 1 FROM `dpl_probe_texts` LIMIT 1')",
                (
                    "writer.insert_batches('dpl_probe_texts', ('id', 'body'), [(0, 'alpha "
                    "harbour gross domestic product'), (1, 'bravo population census "
                    "estimate'), (2, 'charlie harbour freight tonnage'), (3, 'delta wage "
                    "median weekly pay'), (4, 'echo gross value added industry'), (5, 'foxtrot "
                    "harbour passenger arrivals'), (6, 'golf population ageing ratio'), (7, "
                    "'hotel inflation consumer prices')])"
                ),
                (
                    "writer.query('SELECT DISTINCT INDEX_NAME FROM "
                    "information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_texts',))"
                ),
                (
                    "writer.execute('ALTER TABLE `dpl_probe_texts` ADD FULLTEXT INDEX "
                    "`ft_body` (`body`) WITH PARSER STANDARD ADD_COLUMNAR_REPLICA_ON_DEMAND')"
                ),
                (
                    'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                    "fts_match_word('harbour', `body`) ORDER BY `id`\")"
                ),
                "time.sleep(5)",
                (
                    'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                    "fts_match_word('harbour', `body`) ORDER BY `id`\")"
                ),
                (
                    "writer.query('SELECT REPLICA_COUNT FROM "
                    "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_vectors',))"
                ),
                "writer.execute('ALTER TABLE `dpl_probe_vectors` SET TIFLASH REPLICA 1')",
                (
                    "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                    "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_vectors',))"
                ),
                "time.sleep(5)",
                (
                    "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                    "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_vectors',))"
                ),
                (
                    "reader.query('EXPLAIN SELECT /*+ "
                    "READ_FROM_STORAGE(TIFLASH[dpl_probe_vectors]) */ COUNT(*), SUM(`id`) FROM "
                    "`dpl_probe_vectors`', None)"
                ),
                (
                    "reader.query('SELECT /*+ READ_FROM_STORAGE(TIFLASH[dpl_probe_vectors]) */ "
                    "COUNT(*), SUM(`id`) FROM `dpl_probe_vectors`')"
                ),
                (
                    "writer.query('SELECT DISTINCT INDEX_NAME FROM "
                    "information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_vectors',))"
                ),
                (
                    "writer.execute('ALTER TABLE `dpl_probe_vectors` ADD VECTOR INDEX "
                    "`vidx_probe_cosine` ((VEC_COSINE_DISTANCE(`embedding`))) USING HNSW')"
                ),
                (
                    "reader.query('EXPLAIN SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) "
                    "AS distance FROM `dpl_probe_vectors` ORDER BY "
                    "VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT 5', "
                    "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,"
                    "-0.15625,0.0693359375]', "
                    "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-"
                    "0.15625,0.0693359375]'))"
                ),
                (
                    "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS "
                    "distance FROM `dpl_probe_vectors` ORDER BY "
                    "VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT 5', "
                    "('[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,"
                    "-0.15625,0.0693359375]', "
                    "'[0.921875,0.3779296875,-0.7373046875,0.0322265625,0.416015625,-0.109375,-"
                    "0.15625,0.0693359375]'))"
                ),
                "returned 12",
            ],
            "report": {
                "provider": "tidb-starter",
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "distributed-transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-index": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "full-text-search": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "select",
                        "status": "verified",
                        "detail": "server 8.0.11-TiDB-v0.0.0-example",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "reader-cannot-write",
                        "status": "verified",
                        "detail": "the server refused a write by the reader (MySQL error 1142)",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-functions",
                        "status": "verified",
                        "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "vector-functions",
                        "status": "verified",
                        "detail": (
                            "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "probe-tables",
                        "status": "verified",
                        "detail": "probe tables exist",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "transactions",
                        "probe": "rollback-commit-atomicity",
                        "status": "verified",
                        "detail": (
                            "rollback, commit and all-or-nothing failure behave as documented"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-column",
                        "status": "verified",
                        "detail": (
                            "JSON column storage, ->> paths and JSON_CONTAINS filters behave "
                            "as documented"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "vector-column",
                        "status": "verified",
                        "detail": "64 8-dimensional vectors round-trip exactly",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "knn-query",
                        "status": "verified",
                        "detail": (
                            "exact k-NN (k=5) by cosine distance matches a brute-force ranking"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "fulltext-index",
                        "status": "verified",
                        "detail": "a FULLTEXT index answered fts_match_word with the expected rows",
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                    {
                        "capability": "columnar-analytics",
                        "probe": "tiflash-replica",
                        "status": "verified",
                        "detail": (
                            "a TiFlash replica became available and served a hinted aggregate"
                        ),
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                    {
                        "capability": "vector-index",
                        "probe": "hnsw-index",
                        "status": "verified",
                        "detail": (
                            "an HNSW cosine index exists and the k-NN plan uses it (annIndex)"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                ],
            },
        },
        "discover: the probe tables cannot be created": {
            "calls": [
                "reader.server_version()",
                "reader.query('SELECT 6 * 7, DATABASE()')",
                "reader.without_statement_check()",
                "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
                "raw.close()",
                (
                    "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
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
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_events` (`run_id` "
                    "CHAR(32) NOT NULL, `seq` INT NOT NULL, PRIMARY KEY (`run_id`, `seq`))')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_documents` "
                    "(`run_id` CHAR(32) NOT NULL, `id` INT NOT NULL, `doc` JSON NOT NULL, "
                    "PRIMARY KEY (`run_id`, `id`))')"
                ),
                "returned 5",
            ],
            "report": {
                "provider": "tidb-starter",
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "observed": "failed",
                    },
                    "transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "distributed-transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-index": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "full-text-search": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "select",
                        "status": "verified",
                        "detail": "server 8.0.11-TiDB-v0.0.0-example",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "reader-cannot-write",
                        "status": "verified",
                        "detail": "the server refused a write by the reader (MySQL error 1142)",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-functions",
                        "status": "verified",
                        "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "vector-functions",
                        "status": "verified",
                        "detail": (
                            "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "probe-tables",
                        "status": "failed",
                        "detail": "permission denied",
                        "error_code": 1142,
                        "elapsed_ms": 1.5,
                    },
                ],
            },
        },
        "discover: TiFlash unavailable": {
            "calls": [
                "reader.server_version()",
                "reader.query('SELECT 6 * 7, DATABASE()')",
                "reader.without_statement_check()",
                "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
                "raw.close()",
                (
                    "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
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
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_events` (`run_id` "
                    "CHAR(32) NOT NULL, `seq` INT NOT NULL, PRIMARY KEY (`run_id`, `seq`))')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_documents` "
                    "(`run_id` CHAR(32) NOT NULL, `id` INT NOT NULL, `doc` JSON NOT NULL, "
                    "PRIMARY KEY (`run_id`, `id`))')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_vectors` (`id` INT "
                    "NOT NULL PRIMARY KEY, `embedding` VECTOR(8) NOT NULL)')"
                ),
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_texts` (`id` INT "
                    "NOT NULL PRIMARY KEY, `body` TEXT NOT NULL)')"
                ),
                "writer.transaction()",
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1)])"
                ),
                "writer.transaction rolled back on _Rollback",
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                (
                    "writer.insert_batches('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1), "
                    "('0123456789abcdef0123456789abcdef', 2)])"
                ),
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                "writer.transaction()",
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 3)])"
                ),
                (
                    "writer.transaction.insert_many('dpl_probe_events', ('run_id', 'seq'), "
                    "[('0123456789abcdef0123456789abcdef', 1)])"
                ),
                "writer.transaction rolled back on MySQLError",
                (
                    "writer.query('SELECT COUNT(*) FROM `dpl_probe_events` WHERE `run_id` = "
                    "%s', ('0123456789abcdef0123456789abcdef',))"
                ),
                (
                    "writer.insert_batches('dpl_probe_documents', ('run_id', 'id', 'doc'), "
                    '[(\'0123456789abcdef0123456789abcdef\', 1, \'{"kind": "gdp", "year": '
                    '2020, "tags": ["a", "b"]}\'), (\'0123456789abcdef0123456789abcdef\', '
                    '2, \'{"kind": "population", "year": 2021, "tags": ["b"]}\'), '
                    '(\'0123456789abcdef0123456789abcdef\', 3, \'{"kind": "gdp", "year": '
                    '2022, "tags": []}\')])'
                ),
                (
                    "writer.query('SELECT `id` FROM `dpl_probe_documents` WHERE `run_id` = %s "
                    "AND `doc`->>\\'$.kind\\' = \\'gdp\\' AND "
                    "JSON_CONTAINS(`doc`->\\'$.tags\\', \\'\"a\"\\') ORDER BY `id`', "
                    "('0123456789abcdef0123456789abcdef',))"
                ),
                "writer.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
                (
                    "writer.insert_batches('dpl_probe_vectors', ('id', 'embedding'), <7102 "
                    "characters, sha256 "
                    "415ff4cede305666f3ecdfae218a5b57cd65f06e549da8b93b7af9b00b85e0e7>)"
                ),
                "reader.query('SELECT `id`, `embedding` FROM `dpl_probe_vectors` ORDER BY `id`')",
                (
                    "reader.query('SELECT `id`, VEC_COSINE_DISTANCE(`embedding`, %s) AS "
                    "distance FROM `dpl_probe_vectors` ORDER BY "
                    "VEC_COSINE_DISTANCE(`embedding`, %s) LIMIT 5', "
                    "('[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.4707031"
                    "25,0.462890625,-0.4482421875]', "
                    "'[-0.9453125,0.728515625,0.580078125,0.1201171875,0.1435546875,-0.47070312"
                    "5,0.462890625,-0.4482421875]'))"
                ),
                "writer.query('SELECT 1 FROM `dpl_probe_texts` LIMIT 1')",
                (
                    "writer.insert_batches('dpl_probe_texts', ('id', 'body'), [(0, 'alpha "
                    "harbour gross domestic product'), (1, 'bravo population census "
                    "estimate'), (2, 'charlie harbour freight tonnage'), (3, 'delta wage "
                    "median weekly pay'), (4, 'echo gross value added industry'), (5, 'foxtrot "
                    "harbour passenger arrivals'), (6, 'golf population ageing ratio'), (7, "
                    "'hotel inflation consumer prices')])"
                ),
                (
                    "writer.query('SELECT DISTINCT INDEX_NAME FROM "
                    "information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_texts',))"
                ),
                (
                    "writer.execute('ALTER TABLE `dpl_probe_texts` ADD FULLTEXT INDEX "
                    "`ft_body` (`body`) WITH PARSER STANDARD ADD_COLUMNAR_REPLICA_ON_DEMAND')"
                ),
                (
                    'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                    "fts_match_word('harbour', `body`) ORDER BY `id`\")"
                ),
                "time.sleep(5)",
                (
                    'reader.query("SELECT `id` FROM `dpl_probe_texts` WHERE '
                    "fts_match_word('harbour', `body`) ORDER BY `id`\")"
                ),
                (
                    "writer.query('SELECT REPLICA_COUNT FROM "
                    "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_vectors',))"
                ),
                "writer.execute('ALTER TABLE `dpl_probe_vectors` SET TIFLASH REPLICA 1')",
                (
                    "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                    "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_vectors',))"
                ),
                "time.sleep(5)",
                (
                    "reader.query('SELECT AVAILABLE, PROGRESS FROM "
                    "information_schema.TIFLASH_REPLICA WHERE TABLE_SCHEMA = DATABASE() AND "
                    "TABLE_NAME = %s', ('dpl_probe_vectors',))"
                ),
                "returned 11",
            ],
            "report": {
                "provider": "tidb-starter",
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "distributed-transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "observed": "failed",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                    "vector-index": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "full-text-search": {
                        "documented": "documented",
                        "observed": "verified",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "select",
                        "status": "verified",
                        "detail": "server 8.0.11-TiDB-v0.0.0-example",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "reader-cannot-write",
                        "status": "verified",
                        "detail": "the server refused a write by the reader (MySQL error 1142)",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-functions",
                        "status": "verified",
                        "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "vector-functions",
                        "status": "verified",
                        "detail": (
                            "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "probe-tables",
                        "status": "verified",
                        "detail": "probe tables exist",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "transactions",
                        "probe": "rollback-commit-atomicity",
                        "status": "verified",
                        "detail": (
                            "rollback, commit and all-or-nothing failure behave as documented"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-column",
                        "status": "verified",
                        "detail": (
                            "JSON column storage, ->> paths and JSON_CONTAINS filters behave "
                            "as documented"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "vector-column",
                        "status": "verified",
                        "detail": "64 8-dimensional vectors round-trip exactly",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "knn-query",
                        "status": "verified",
                        "detail": (
                            "exact k-NN (k=5) by cosine distance matches a brute-force ranking"
                        ),
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "full-text-search",
                        "probe": "fulltext-index",
                        "status": "verified",
                        "detail": "a FULLTEXT index answered fts_match_word with the expected rows",
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                    {
                        "capability": "columnar-analytics",
                        "probe": "tiflash-replica",
                        "status": "failed",
                        "detail": "the TiFlash replica was not available within 4 s",
                        "error_code": None,
                        "elapsed_ms": 5001.5,
                    },
                ],
            },
        },
        "discover: everything fails": {
            "calls": [
                "reader.server_version()",
                "reader.without_statement_check()",
                "raw.execute('CREATE TABLE `dpl_probe_reader_denied` (id INT)')",
                "raw.close()",
                (
                    "reader.query(\"SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), "
                    "JSON_EXTRACT(%s, '$.nested.value'), JSON_CONTAINS(%s, '2', '$.tags'), "
                    'JSON_VALID(%s)", (\'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    '{"value": 7.5}}\', \'{"kind": "gdp", "tags": [1, 2, 3], "nested": '
                    "{\"value\": 7.5}}', 'not json'))"
                ),
                (
                    "reader.query('SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, "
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
                (
                    "writer.execute('CREATE TABLE IF NOT EXISTS `dpl_probe_events` (`run_id` "
                    "CHAR(32) NOT NULL, `seq` INT NOT NULL, PRIMARY KEY (`run_id`, `seq`))')"
                ),
                "returned 5",
            ],
            "report": {
                "provider": "tidb-starter",
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "observed": "failed",
                    },
                    "transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "distributed-transactions": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "observed": "failed",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "observed": "failed",
                    },
                    "vector-index": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                    "full-text-search": {
                        "documented": "documented",
                        "observed": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "select",
                        "status": "failed",
                        "detail": "the connection was lost",
                        "error_code": 2013,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "reader-cannot-write",
                        "status": "failed",
                        "detail": "the write failed for another reason",
                        "error_code": None,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-functions",
                        "status": "failed",
                        "detail": "the connection was lost",
                        "error_code": 2013,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "vector-functions",
                        "status": "failed",
                        "detail": "the connection was lost",
                        "error_code": 2013,
                        "elapsed_ms": 1.5,
                    },
                    {
                        "capability": "relational-sql",
                        "probe": "probe-tables",
                        "status": "failed",
                        "detail": "permission denied",
                        "error_code": 1142,
                        "elapsed_ms": 1.5,
                    },
                ],
            },
        },
        "full report, documented profile": {
            "provider": "tidb-starter",
            "capabilities": {
                "relational-sql": {
                    "documented": "documented",
                    "observed": "verified",
                },
                "transactions": {
                    "documented": "documented",
                    "observed": "verified",
                },
                "distributed-transactions": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "columnar-analytics": {
                    "documented": "documented",
                    "observed": "verified",
                },
                "json-documents": {
                    "documented": "documented",
                    "observed": "verified",
                },
                "vector-storage": {
                    "documented": "documented",
                    "observed": "verified",
                },
                "vector-similarity": {
                    "documented": "documented",
                    "observed": "verified",
                },
                "vector-index": {
                    "documented": "documented",
                    "observed": "verified",
                },
                "full-text-search": {
                    "documented": "documented",
                    "observed": "verified",
                },
            },
            "probes": [
                {
                    "capability": "relational-sql",
                    "probe": "select",
                    "status": "verified",
                    "detail": "server 8.0.11-TiDB-v0.0.0-example",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "relational-sql",
                    "probe": "reader-cannot-write",
                    "status": "verified",
                    "detail": "the server refused a write by the reader (MySQL error 1142)",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "json-documents",
                    "probe": "json-functions",
                    "status": "verified",
                    "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-similarity",
                    "probe": "vector-functions",
                    "status": "verified",
                    "detail": (
                        "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"
                    ),
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "relational-sql",
                    "probe": "probe-tables",
                    "status": "verified",
                    "detail": "probe tables exist",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "transactions",
                    "probe": "rollback-commit-atomicity",
                    "status": "verified",
                    "detail": "rollback, commit and all-or-nothing failure behave as documented",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "json-documents",
                    "probe": "json-column",
                    "status": "verified",
                    "detail": (
                        "JSON column storage, ->> paths and JSON_CONTAINS filters behave as "
                        "documented"
                    ),
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-storage",
                    "probe": "vector-column",
                    "status": "verified",
                    "detail": "64 8-dimensional vectors round-trip exactly",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-similarity",
                    "probe": "knn-query",
                    "status": "verified",
                    "detail": "exact k-NN (k=5) by cosine distance matches a brute-force ranking",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "full-text-search",
                    "probe": "fulltext-index",
                    "status": "verified",
                    "detail": "a FULLTEXT index answered fts_match_word with the expected rows",
                    "error_code": None,
                    "elapsed_ms": 5001.5,
                },
                {
                    "capability": "columnar-analytics",
                    "probe": "tiflash-replica",
                    "status": "verified",
                    "detail": "a TiFlash replica became available and served a hinted aggregate",
                    "error_code": None,
                    "elapsed_ms": 5001.5,
                },
                {
                    "capability": "vector-index",
                    "probe": "hnsw-index",
                    "status": "verified",
                    "detail": "an HNSW cosine index exists and the k-NN plan uses it (annIndex)",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
            ],
        },
        "full report, deployment's evidence": {
            "provider": "tidb-starter",
            "capabilities": {
                "relational-sql": {
                    "documented": "verified",
                    "observed": "verified",
                },
                "transactions": {
                    "documented": "verified",
                    "observed": "verified",
                },
                "distributed-transactions": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "columnar-analytics": {
                    "documented": "verified",
                    "observed": "verified",
                },
                "json-documents": {
                    "documented": "verified",
                    "observed": "verified",
                },
                "vector-storage": {
                    "documented": "verified",
                    "observed": "verified",
                },
                "vector-similarity": {
                    "documented": "verified",
                    "observed": "verified",
                },
                "vector-index": {
                    "documented": "unknown",
                    "observed": "verified",
                },
                "full-text-search": {
                    "documented": "unsupported",
                    "observed": "verified",
                },
            },
            "probes": [
                {
                    "capability": "relational-sql",
                    "probe": "select",
                    "status": "verified",
                    "detail": "server 8.0.11-TiDB-v0.0.0-example",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "relational-sql",
                    "probe": "reader-cannot-write",
                    "status": "verified",
                    "detail": "the server refused a write by the reader (MySQL error 1142)",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "json-documents",
                    "probe": "json-functions",
                    "status": "verified",
                    "detail": "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-similarity",
                    "probe": "vector-functions",
                    "status": "verified",
                    "detail": (
                        "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"
                    ),
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "relational-sql",
                    "probe": "probe-tables",
                    "status": "verified",
                    "detail": "probe tables exist",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "transactions",
                    "probe": "rollback-commit-atomicity",
                    "status": "verified",
                    "detail": "rollback, commit and all-or-nothing failure behave as documented",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "json-documents",
                    "probe": "json-column",
                    "status": "verified",
                    "detail": (
                        "JSON column storage, ->> paths and JSON_CONTAINS filters behave as "
                        "documented"
                    ),
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-storage",
                    "probe": "vector-column",
                    "status": "verified",
                    "detail": "64 8-dimensional vectors round-trip exactly",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "vector-similarity",
                    "probe": "knn-query",
                    "status": "verified",
                    "detail": "exact k-NN (k=5) by cosine distance matches a brute-force ranking",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
                {
                    "capability": "full-text-search",
                    "probe": "fulltext-index",
                    "status": "verified",
                    "detail": "a FULLTEXT index answered fts_match_word with the expected rows",
                    "error_code": None,
                    "elapsed_ms": 5001.5,
                },
                {
                    "capability": "columnar-analytics",
                    "probe": "tiflash-replica",
                    "status": "verified",
                    "detail": "a TiFlash replica became available and served a hinted aggregate",
                    "error_code": None,
                    "elapsed_ms": 5001.5,
                },
                {
                    "capability": "vector-index",
                    "probe": "hnsw-index",
                    "status": "verified",
                    "detail": "an HNSW cosine index exists and the k-NN plan uses it (annIndex)",
                    "error_code": None,
                    "elapsed_ms": 1.5,
                },
            ],
        },
        "full report, nothing registered": (
            "raised KeyError: \"Unknown provider 'tidb-starter'; known: .\""
        ),
        "full report, another provider only": (
            "raised KeyError: \"Unknown provider 'tidb-starter'; known: example-other.\""
        ),
        "constructed report, observed": {
            "object-storage": "skipped",
            "relational-sql": "skipped",
            "transactions": "skipped",
            "distributed-transactions": "skipped",
            "columnar-analytics": "skipped",
            "json-documents": "skipped",
            "vector-storage": "skipped",
            "vector-similarity": "skipped",
            "vector-index": "verified",
            "full-text-search": "failed",
            "document-store": "skipped",
            "change-streams": "verified",
            "hybrid-execution": "skipped",
            "iceberg-tables": "skipped",
            "ducklake-tables": "skipped",
            "event-broker": "skipped",
        },
        "constructed report, documented profile": {
            "provider": "tidb-starter",
            "capabilities": {
                "relational-sql": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "transactions": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "distributed-transactions": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "columnar-analytics": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "json-documents": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "vector-storage": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "vector-similarity": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "vector-index": {
                    "documented": "documented",
                    "observed": "verified",
                },
                "full-text-search": {
                    "documented": "documented",
                    "observed": "failed",
                },
                "document-store": {
                    "documented": "unknown",
                    "observed": "skipped",
                },
                "change-streams": {
                    "documented": "unknown",
                    "observed": "verified",
                },
            },
            "probes": [
                {
                    "capability": "vector-index",
                    "probe": "hnsw-index",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "fulltext-index",
                    "status": "failed",
                    "detail": "x",
                    "error_code": 1105,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "other",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "document-store",
                    "probe": "example",
                    "status": "skipped",
                    "detail": "not run",
                    "error_code": None,
                    "elapsed_ms": 0.1,
                },
                {
                    "capability": "change-streams",
                    "probe": "example",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 12.3,
                },
            ],
        },
        "constructed report, deployment's evidence": {
            "provider": "tidb-starter",
            "capabilities": {
                "relational-sql": {
                    "documented": "verified",
                    "observed": "skipped",
                },
                "transactions": {
                    "documented": "verified",
                    "observed": "skipped",
                },
                "distributed-transactions": {
                    "documented": "documented",
                    "observed": "skipped",
                },
                "columnar-analytics": {
                    "documented": "verified",
                    "observed": "skipped",
                },
                "json-documents": {
                    "documented": "verified",
                    "observed": "skipped",
                },
                "vector-storage": {
                    "documented": "verified",
                    "observed": "skipped",
                },
                "vector-similarity": {
                    "documented": "verified",
                    "observed": "skipped",
                },
                "vector-index": {
                    "documented": "unknown",
                    "observed": "verified",
                },
                "full-text-search": {
                    "documented": "unsupported",
                    "observed": "failed",
                },
                "document-store": {
                    "documented": "unknown",
                    "observed": "skipped",
                },
                "change-streams": {
                    "documented": "unknown",
                    "observed": "verified",
                },
            },
            "probes": [
                {
                    "capability": "vector-index",
                    "probe": "hnsw-index",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "fulltext-index",
                    "status": "failed",
                    "detail": "x",
                    "error_code": 1105,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "full-text-search",
                    "probe": "other",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "document-store",
                    "probe": "example",
                    "status": "skipped",
                    "detail": "not run",
                    "error_code": None,
                    "elapsed_ms": 0.1,
                },
                {
                    "capability": "change-streams",
                    "probe": "example",
                    "status": "verified",
                    "detail": "ok",
                    "error_code": None,
                    "elapsed_ms": 12.3,
                },
            ],
        },
        "constructed report, nothing registered": (
            "raised KeyError: \"Unknown provider 'tidb-starter'; known: .\""
        ),
        "constructed report, another provider only": (
            "raised KeyError: \"Unknown provider 'tidb-starter'; known: example-other.\""
        ),
        "module": [
            (
                "('dpl_probe_events', 'dpl_probe_documents', 'dpl_probe_vectors', "
                "'dpl_probe_texts', 8, 64, 'vidx_probe_cosine')"
            ),
            (
                "('alpha harbour gross domestic product', 'bravo population census estimate', "
                "'charlie harbour freight tonnage', 'delta wage median weekly pay', 'echo "
                "gross value added industry', 'foxtrot harbour passenger arrivals', 'golf "
                "population ageing ratio', 'hotel inflation consumer prices')"
            ),
            "'RuntimeError'",
        ],
    },
    "quota": {
        "every figure": [
            (
                "client.query('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, %s)', "
                "('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                "'METRICS_SCHEMA'))"
            ),
            (
                "client.query('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                "t.TABLE_NAME = r.TABLE_NAME')"
            ),
            "client.query('SELECT COUNT(*) FROM information_schema.PROCESSLIST')",
            (
                "Measurement(provider_id='tidb-starter', metric='row-storage', value=1048576, "
                "unit='bytes', method='information_schema.TABLES DATA_LENGTH + INDEX_LENGTH "
                "(statistics)', measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='columnar-storage', "
                "value=2097152, unit='bytes', method='row-storage estimate x TiFlash "
                "REPLICA_COUNT per replicated table', measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='request-units', value=None, "
                "unit='request-units', method=\"not exposed through SQL on Starter; read the "
                "console's usage page\", measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='connections', value=3, "
                "unit='connections', method=\"information_schema.PROCESSLIST (this identity's "
                "sessions)\", measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.LOWER_BOUND: 'lower-bound'>)"
            ),
        ],
        "no TiFlash privilege": [
            (
                "client.query('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, %s)', "
                "('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                "'METRICS_SCHEMA'))"
            ),
            (
                "client.query('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                "t.TABLE_NAME = r.TABLE_NAME')"
            ),
            "client.query('SELECT COUNT(*) FROM information_schema.PROCESSLIST')",
            (
                "Measurement(provider_id='tidb-starter', metric='row-storage', value=12345, "
                "unit='bytes', method='information_schema.TABLES DATA_LENGTH + INDEX_LENGTH "
                "(statistics)', measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='columnar-storage', "
                "value=None, unit='bytes', method='not measured: permission denied', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='request-units', value=None, "
                "unit='request-units', method=\"not exposed through SQL on Starter; read the "
                "console's usage page\", measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='connections', value=1, "
                "unit='connections', method=\"information_schema.PROCESSLIST (this identity's "
                "sessions)\", measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.LOWER_BOUND: 'lower-bound'>)"
            ),
        ],
        "nothing measurable": [
            (
                "client.query('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, %s)', "
                "('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                "'METRICS_SCHEMA'))"
            ),
            (
                "client.query('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                "t.TABLE_NAME = r.TABLE_NAME')"
            ),
            "client.query('SELECT COUNT(*) FROM information_schema.PROCESSLIST')",
            (
                "Measurement(provider_id='tidb-starter', metric='row-storage', value=None, "
                "unit='bytes', method='not measured: the connection was lost', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='columnar-storage', "
                "value=None, unit='bytes', method='not measured: the server rejected the "
                "request', measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.ESTIMATED: "
                "'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='request-units', value=None, "
                "unit='request-units', method=\"not exposed through SQL on Starter; read the "
                "console's usage page\", measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='connections', value=None, "
                "unit='connections', method='not measured: timed out', "
                "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                "'lower-bound'>)"
            ),
        ],
        "values the client cannot convert": [
            (
                "client.query('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, %s)', "
                "('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                "'METRICS_SCHEMA'))"
            ),
            (
                "client.query('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                "t.TABLE_NAME = r.TABLE_NAME')"
            ),
            "client.query('SELECT COUNT(*) FROM information_schema.PROCESSLIST')",
            (
                "Measurement(provider_id='tidb-starter', metric='row-storage', value=None, "
                "unit='bytes', method='not measured: the server returned a non-integer where "
                "one was expected', measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='columnar-storage', "
                "value=None, unit='bytes', method='not measured: the server returned a "
                "non-integer where one was expected', measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='request-units', value=None, "
                "unit='request-units', method=\"not exposed through SQL on Starter; read the "
                "console's usage page\", measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='connections', value=None, "
                "unit='connections', method='not measured: the server returned a non-integer "
                "where one was expected', measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.LOWER_BOUND: 'lower-bound'>)"
            ),
        ],
        "digit strings and zero": [
            (
                "client.query('SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) FROM "
                "information_schema.TABLES WHERE TABLE_SCHEMA NOT IN (%s, %s, %s, %s, %s)', "
                "('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', "
                "'METRICS_SCHEMA'))"
            ),
            (
                "client.query('SELECT COALESCE(SUM((t.DATA_LENGTH + t.INDEX_LENGTH) * "
                "r.REPLICA_COUNT), 0) FROM information_schema.TIFLASH_REPLICA r JOIN "
                "information_schema.TABLES t ON t.TABLE_SCHEMA = r.TABLE_SCHEMA AND "
                "t.TABLE_NAME = r.TABLE_NAME')"
            ),
            "client.query('SELECT COUNT(*) FROM information_schema.PROCESSLIST')",
            (
                "Measurement(provider_id='tidb-starter', metric='row-storage', value=0, "
                "unit='bytes', method='information_schema.TABLES DATA_LENGTH + INDEX_LENGTH "
                "(statistics)', measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='columnar-storage', value=0, "
                "unit='bytes', method='row-storage estimate x TiFlash REPLICA_COUNT per "
                "replicated table', measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.ESTIMATED: 'estimated'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='request-units', value=None, "
                "unit='request-units', method=\"not exposed through SQL on Starter; read the "
                "console's usage page\", measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.MEASURED: 'measured'>)"
            ),
            (
                "Measurement(provider_id='tidb-starter', metric='connections', value=7, "
                "unit='connections', method=\"information_schema.PROCESSLIST (this identity's "
                "sessions)\", measured_at='2026-12-07T12:00:00+00:00', "
                "basis=<Basis.LOWER_BOUND: 'lower-bound'>)"
            ),
        ],
        "module": [
            "('mysql', 'sys', 'INFORMATION_SCHEMA', 'PERFORMANCE_SCHEMA', 'METRICS_SCHEMA')",
        ],
    },
}


TIDB_MODULES = SimpleNamespace(
    vector=connectors_vector,
    identities=connectors_identities,
    capabilities=connectors_capabilities,
    quota=connectors_quota,
    client=mysql_client,
    settings=tidb_settings,
    model=core_providers,
)
"""This package's modules, in the roles the scenarios give the lab's."""
TIDB_CASES = [(scenario, case) for scenario, cases in TIDB_FROZEN.items() for case in cases]
CLASSES = (string.ascii_lowercase, string.ascii_uppercase, string.digits)
"""The character classes every generated password contains."""


@pytest.fixture(scope="module")
def tidb_reports(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, Any]]:
    """Every scenario run once on this package's modules; the registry is restored afterwards.

    ``register`` empties the registry and installs the given providers with
    ``install_providers``, as a deployment does.
    """
    root = tmp_path_factory.mktemp("tidb")
    saved = provider_registry.REGISTRATIONS, provider_registry._registered

    def register(providers: Any) -> None:
        provider_registry.REGISTRATIONS = ExtensionPoint("test providers")
        provider_registry._registered = {}
        provider_registry.install_providers(providers)

    try:
        return {
            name: run(TIDB_MODULES, root / name, register) for name, run in TIDB_SCENARIOS.items()
        }
    finally:
        provider_registry.REGISTRATIONS, provider_registry._registered = saved


@pytest.mark.parametrize(("scenario", "case"), TIDB_CASES)
def test_tidb_calls_and_outcomes_are_frozen(
    tidb_reports: dict[str, dict[str, Any]], scenario: str, case: str
) -> None:
    assert tidb_reports[scenario][case] == TIDB_FROZEN[scenario][case]


def test_every_tidb_case_is_frozen(tidb_reports: dict[str, dict[str, Any]]) -> None:
    assert {name: set(cases) for name, cases in tidb_reports.items()} == {
        name: set(cases) for name, cases in TIDB_FROZEN.items()
    }


def test_the_scenario_provider_is_the_documented_profile() -> None:
    """The reports above were built over the documented TiDB Cloud Starter profile itself."""
    assert tidb_provider(core_providers) == documented.TIDB_STARTER


def test_no_generated_password_is_frozen() -> None:
    """Passwords appear as their shape only: no 32-character token mixes all three classes.

    The one exception is the alphabet itself, which is frozen on purpose.
    """
    text = repr(TIDB_FROZEN)
    alphabet = string.ascii_letters + string.digits
    for token in re.findall(r"[A-Za-z0-9]{32,}", text):
        if token == alphabet:
            continue
        classes = [any(char in members for char in token) for members in CLASSES]
        assert not all(classes), "a generated password value was frozen"
    shape = "32 characters; lower, upper, digit; 0 others"
    assert text.count(f"<generated password 1: {shape}>") > 10


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
