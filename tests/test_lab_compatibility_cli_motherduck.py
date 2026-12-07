"""Byte-equality with data-platform-lab for the MotherDuck CLI.

The prog string, every message, refusal and sanitised error, the exit codes, the JSON the
commands print and write, and every statement the MotherDuck CLI sends through the analytical
engine must not change when the lab's ``data-platform-lab motherduck`` starts calling these
functions: operators and workflows read that output, and the lab's publication reports, ledger
rows, reconciliations and quota figures are compared with earlier ones. Every expected value
below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a ``git archive`` export
of ``python/src`` with DataExcept 1.2.0) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and
frozen here. The scenario code is shared: it is the code that ran against the lab. MotherDuck is
one in-memory DuckDB database behind recording stand-ins for its connections, never a service;
the token is fake and appears only as ``<MOTHERDUCK_TOKEN>``. The capability probes' synthetic
vectors come from a neutral seed in both runs (the lab's seed is frozen by
``test_lab_compatibility_motherduck``). Only argparse's own usage wrapping and choice quoting,
which differ between Python versions, are normalised (``_lines``). This package runs in lab
mode: ``DEFAULT_CACHE`` is the lab's research cache, as the lab's root sets it. All inputs are
neutral examples.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
from collections.abc import Callable, Iterator
from contextlib import chdir, contextmanager, redirect_stderr, redirect_stdout
from datetime import UTC, date, datetime, timedelta
from functools import partial
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_core import tables as core_tables
from data_platform_core.config import errors as core_errors
from data_platform_core.config import providers as core_providers
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors import vector as connectors_vector
from data_platform_connectors.analytical import engine as analytical_engine
from data_platform_connectors.analytical.motherduck import capabilities as connectors_capabilities
from data_platform_connectors.analytical.motherduck import publication as motherduck_publication
from data_platform_connectors.analytical.motherduck import quota as connectors_quota
from data_platform_connectors.cli import motherduck as connectors_motherduck_cli
from data_platform_connectors.cli import support as connectors_cli_support
from data_platform_connectors.providers import registry as provider_registry

pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# motherduck/cli.py (with the analytical/engine.py and motherduck/ modules it calls,
# config/motherduck.py, publishing/cli_support.py, config/providers.py and tables.py) at
# SOURCE_COMMIT. Each scenario takes ``modules``, the modules it drives in the roles the lab's
# play (``cli`` for the MotherDuck CLI and ``support`` for the shared CLI support; ``engine``,
# ``capabilities``, ``publication`` and ``quota``, whose seams a case patches; ``vector``, whose
# helpers the probe vectors come from; ``model``, the provider model; ``tables`` and ``errors``
# for the exceptions a resolver or an exporter raises), a scratch directory, and ``register``,
# which makes a mapping of providers the registry the quota figures, the quota gate and the
# capability report read. MotherDuck is one in-memory DuckDB database behind a recording
# stand-in for its connections, after the lab's own command tests; the default engines meet a
# recording stand-in for the duckdb module that fails every ``md:`` connection. No command
# reaches a network. Every input is a neutral example and the token is fake.

LONG = 600
"""A logged argument whose ``repr`` is longer is logged as its length and SHA-256."""
TOKEN = "exampleAAAA.exampleBBBB.exampleCCCC"
"""Shaped like a MotherDuck token; not a credential."""
DATABASE = "example_db"
ORGANIZATION = "example_user"
CATALOG = "c" * 64
PARQUET = "0123456789abcdef" * 4
DATASET = "example-dataset.observations"
TABLE = f"observations__{PARQUET[:12]}"
CLOCK = datetime(2026, 12, 7, 12, 0, 0)
"""What ``datetime.now`` returns in the CLI, publication and quota modules (in the given zone)."""
VERSIONS = ("v0.0.0-example", "v0.0.0-example-extension")
"""What the stand-in answers to ``SELECT version(), md_version()``."""
NEUTRAL_SEED = "example-seed"
"""The seed of the probe vectors in every run: the capability module's own test freezes seeds."""
ENVIRONMENT = {"COLUMNS": "100", "PYTHON_COLORS": "0", "NO_COLOR": "1", "FORCE_COLOR": None}
"""Process settings while a command runs: argparse wraps at 100 columns, never in colour."""
PLAN = "\n".join(
    (
        "╭─ Download Source (L) ─────╮",
        "╭─ Hash Join (L) ───────────╮",
        "╭─ Download Sink (R) ───────╮",
        "╭─ Hash Group By (R) ───────╮",
        "╭─ Seq Scan (R) ────────────╮",
    )
)
"""The plan every remote and hybrid ``EXPLAIN`` returns, with MotherDuck's operator markers."""
_CHOICES = re.compile(r"\(choose from (?P<choices>.*)\)$")
_CREATE_DATABASE = re.compile(r'CREATE DATABASE IF NOT EXISTS "(\w+)"')
_SAAS_REFUSED = ("read_csv(", "duckdb_extensions(", "md_user_info(")


def _lines(text: str) -> list[str]:
    """``text`` as lines, with each argparse usage on one line and invalid choices unquoted.

    Python 3.13 wraps a long usage differently from 3.11 and 3.12, and Python 3.12 stopped
    quoting the choices of an invalid-choice error. Neither comes from the CLI, so neither is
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
        self.hidden: dict[str, str] = {TOKEN: "<MOTHERDUCK_TOKEN>"}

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


def _home(path: Any) -> str:
    """A path under the home directory as ``~/<posix path>``; any other path as it is."""
    try:
        return "~/" + Path(path).relative_to(Path.home()).as_posix()
    except ValueError:
        return Path(path).as_posix()


def _arrow(table: Any) -> _Shown:
    """An Arrow table as its columns, their types and its row count."""
    columns = ", ".join(f"{field.name} {field.type}" for field in table.schema)
    return _Shown(f"<Arrow table ({columns}), {table.num_rows} rows>")


# Driver errors, named like DuckDB's: the engine keeps only the class name and a fixed phrase.


class PermissionException(Exception):
    """Named like ``duckdb.PermissionException``."""


class IOException(Exception):
    """Named like ``duckdb.IOException``."""


class Error(Exception):
    """Named like ``duckdb.Error``, which carries MotherDuck's plan message."""


# MotherDuck: one in-memory DuckDB database behind recording sessions.


class _Session:
    """One recorded session: a cursor on the service, or a local in-memory database.

    A remote (``saas``) session refuses what SaaS mode refuses. A statement containing a key of
    the service's ``failures`` raises that exception instead of running, except in a local
    session, which stands for the client's own process.
    """

    def __init__(self, service: _Service, label: str, *, saas: bool, database: str | None) -> None:
        duckdb = import_module("duckdb")
        self.service = service
        self.label = label
        self.saas = saas
        self.local = label.startswith("local")
        self.cursor: Any = duckdb.connect(":memory:") if self.local else service.database.cursor()
        service.log.add(f"{label}: connected")
        if database is not None:
            self.cursor.execute(f"USE {database}")
            self.cursor.execute(f"SET search_path = '{database}.main,memory.main'")

    def _admit(self, operation: str, sql: str, parameters: Any) -> None:
        self.service.log.record(f"{self.label}.{operation}", sql, parameters)
        if self.saas and any(marker in sql for marker in _SAAS_REFUSED):
            raise PermissionException("refused in SaaS mode")
        for marker, failure in self.service.failures.items():
            if marker in sql and not self.local:
                raise failure

    def execute(self, sql: str, parameters: list[object] | None = None) -> Any:
        self._admit("execute", sql, parameters)
        match = _CREATE_DATABASE.fullmatch(sql)
        if match:
            self.service.create_database(match.group(1))
            return self.cursor.execute("SELECT 1")
        if sql == "SELECT version(), md_version()":
            return self.cursor.execute("SELECT ?, ?", list(VERSIONS))
        if sql.startswith("EXPLAIN "):
            self.cursor.execute(sql, parameters)  # the statement must still bind
            return self.cursor.execute(
                "SELECT 'physical_plan' AS explain_key, ? AS explain_value", [PLAN]
            )
        return self.cursor.execute(sql, parameters)

    def sql(self, query: str, params: list[object] | None = None) -> Any:
        self._admit("sql", query, params)
        return self.cursor.sql(query, params=params)

    def extract_statements(self, query: str) -> Any:
        return self.cursor.extract_statements(query)

    def register(self, name: str, table: Any) -> None:
        self.service.log.record(f"{self.label}.register", name, _arrow(table))
        self.cursor.register(name, table)

    def unregister(self, name: str) -> None:
        self.service.log.record(f"{self.label}.unregister", name)
        self.cursor.unregister(name)

    def close(self) -> None:
        self.service.log.add(f"{self.label}.close()")
        self.cursor.close()


class _Service:
    """MotherDuck: the target database, ``md_information_schema`` and the account macros."""

    def __init__(self, modules: Any, log: _Log, *, database_exists: bool = True) -> None:
        duckdb = import_module("duckdb")
        self.modules = modules
        self.log = log
        self.database = duckdb.connect(":memory:")
        self.failures: dict[str, Exception] = {}
        self.saas = True
        self.opened = 0
        for ddl in (
            "ATTACH ':memory:' AS md_information_schema",
            # Session variables are per connection, so the account lives in a table.
            "CREATE TABLE md_information_schema.main.account (plan VARCHAR, org_name VARCHAR)",
            f"INSERT INTO md_information_schema.main.account VALUES "
            f"('free', '{ORGANIZATION}''s Organization')",
            "CREATE MACRO md_version() AS 'unused'",
            f"CREATE MACRO md_user_info() AS TABLE SELECT 'u-1' AS user_id, "
            f"'{ORGANIZATION}' AS username, 'o-1' AS org_id, org_name, plan AS org_type, "
            "'example-region-1' AS region FROM md_information_schema.main.account",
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
            self.create_database(DATABASE)

    def create_database(self, name: str) -> None:
        self.database.execute(f"ATTACH ':memory:' AS {name}")
        self.database.execute("INSERT INTO md_information_schema.main.databases VALUES (?)", [name])
        self.database.execute(
            "INSERT INTO md_information_schema.main.storage_info VALUES (?, 12288, 0, 0, 0)",
            [name],
        )

    def run(self, sql: str, parameters: list[object] | None = None) -> None:
        """Change the service behind the CLI's back (not logged)."""
        self.database.execute(sql, parameters)

    def engines(self, settings: Any, policy: Any, with_database: bool, read_only: bool) -> Any:
        """The CLI's engine factory: every engine it asks for is logged and labelled."""
        self.opened += 1
        label = f"{policy.value}#{self.opened}"
        shown = (
            None
            if settings is None
            else (settings.database, settings.schema, settings.connection_config())
        )
        self.log.record(
            "engines",
            shown,
            policy.value,
            with_database=with_database,
            read_only=read_only,
        )
        self.log.add(f"  -> {label}")
        local = policy is self.modules.engine.Policy.LOCAL
        saas = self.saas and policy is self.modules.engine.Policy.REMOTE
        database = settings.database if settings is not None and with_database else None

        def connect() -> _Session:
            return _Session(self, label, saas=saas, database=None if local else database)

        return self.modules.engine.AnalyticalEngine(policy, connect, read_only=read_only)

    def close(self) -> None:
        self.database.close()


class _Time:
    """A stand-in for :mod:`time`: ``perf_counter`` moves on by 1.5 ms at every call."""

    def __init__(self) -> None:
        self.now = 100.0

    def perf_counter(self) -> float:
        self.now += 0.0015
        return self.now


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
    fromtimestamp = staticmethod(datetime.fromtimestamp)


class _Vectors:
    """The vector helpers, with every probe vector drawn from :data:`NEUTRAL_SEED`."""

    def __init__(self, log: _Log, vector: Any) -> None:
        self.log = log
        self.vector = vector

    def synthetic_vectors(self, count: int, dimensions: int, *, seed: str) -> Any:
        self.log.record("vector.synthetic_vectors", count, dimensions)
        return self.vector.synthetic_vectors(count, dimensions, seed=NEUTRAL_SEED)

    def nearest(self, *args: Any) -> Any:
        return self.vector.nearest(*args)


class _DuckDB:
    """A recording stand-in for the duckdb module of the default engines.

    A local database is a real in-memory DuckDB; every ``md:`` connection fails as an
    unreachable service does.
    """

    def __init__(self, log: _Log) -> None:
        self.log = log

    def connect(self, database: str, **kwargs: Any) -> Any:
        self.log.record("duckdb.connect", database, **kwargs)
        if database.startswith("md:"):
            raise IOException("example: the service cannot be reached")
        return import_module("duckdb").connect(database, **kwargs)


class _Exported:
    """What the recording exporter reports for one export."""

    def __init__(self, path: str, rows: int, columns: tuple[str, ...]) -> None:
        self.path, self.rows, self.columns = path, rows, columns

    def describe(self) -> dict[str, object]:
        return {"path": self.path, "rows": self.rows, "columns": list(self.columns)}


class _Exporter:
    """A Parquet exporter: logs its arguments, reads the result, then reports or refuses."""

    def __init__(self, log: _Log, refusal: Exception | None = None) -> None:
        self.log = log
        self.refusal = refusal

    def __call__(self, engine: Any, sql: str, parameters: Any, path: Path) -> _Exported:
        self.log.record("exporter", engine.policy.value, sql, list(parameters), path.as_posix())
        if self.refusal is not None:
            raise self.refusal
        table = engine.arrow(sql, parameters)
        return _Exported(path.as_posix(), table.num_rows, tuple(table.column_names))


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


def _token(expires: datetime | None) -> str:
    """A JWT-shaped token whose payload holds only ``exp`` (or no claim at all)."""

    def part(value: dict[str, object]) -> str:
        text = json.dumps(value, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(text).decode("ascii").rstrip("=")

    claims: dict[str, object] = {} if expires is None else {"exp": int(expires.timestamp())}
    return f"{part({'alg': 'HS256', 'typ': 'JWT'})}.{part(claims or {'sub': 'example'})}.signature"


def _settings(**changes: str | None) -> dict[str, str]:
    """The ``.env.motherduck`` file: the defaults with ``changes``; ``None`` leaves a name out."""
    values: dict[str, str | None] = {
        "MOTHERDUCK_TOKEN": TOKEN,
        "MOTHERDUCK_ORGANIZATION": ORGANIZATION,
        "MOTHERDUCK_DATABASE": DATABASE,
        "MOTHERDUCK_SCHEMA": "main",
        **changes,
    }
    text = "".join(f"{key}={value}\n" for key, value in values.items() if value is not None)
    return {".env.motherduck": text}


class _Run:
    """One case: a service, a root directory with the settings, and the commands run there."""

    def __init__(
        self,
        modules: Any,
        root: Path,
        *,
        files: dict[str, str] | None = None,
        database_exists: bool = True,
    ) -> None:
        self.modules = modules
        self.root = root.absolute()
        self.log = _Log()
        self.service = _Service(modules, self.log, database_exists=database_exists)
        root.mkdir(parents=True)
        (root / ".env.example").write_text("", encoding="utf-8")
        for name, text in (_settings() if files is None else files).items():
            (root / name).write_bytes(text.encode("utf-8"))
            for line in text.splitlines():
                if line.startswith("MOTHERDUCK_TOKEN="):
                    self.log.hidden[line.partition("=")[2]] = "<MOTHERDUCK_TOKEN>"

    def scrub(self, text: str) -> str:
        for root in {self.root, self.root.resolve()}:
            for form in (str(root), json.dumps(str(root))[1:-1]):
                text = text.replace(form, "<root>")
        return self.log.scrub(text)

    def argument(self, item: str) -> str:
        """``item`` scrubbed, with a path under the root in POSIX form."""
        text = self.scrub(item)
        return text.replace("\\", "/") if text.startswith("<root>") else text

    def command(
        self,
        argv: list[str],
        *,
        environ: dict[str, str] | None = None,
        default_engines: bool = False,
    ) -> dict[str, Any]:
        """Run the CLI in the root: calls, exit status, output and new or changed files."""
        modules = self.modules
        environ = {"DPL_ENV_DIR": str(self.root), **(environ or {})}
        before = {path for path in self.root.rglob("*") if path.is_file()}
        texts = {path: path.read_bytes() for path in before}
        stdout, stderr = io.StringIO(), io.StringIO()
        start = len(self.log.log)
        status: Any = 0
        patches = (
            (modules.engine, "time", _Time()),
            (modules.capabilities, "time", _Time()),
            (modules.capabilities, "vector", _Vectors(self.log, modules.vector)),
            (modules.publication, "datetime", _Clock),
            (modules.quota, "datetime", _Clock),
            (modules.cli, "datetime", _Clock),
        )
        main = modules.cli.main
        call = partial(main, argv, environ=environ)
        if not default_engines:
            call = partial(call, engines=self.service.engines)
        with _patched(*patches), chdir(self.root), redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                call()
            except SystemExit as error:
                status = error.code
            except Exception as error:
                status = f"raised {type(error).__name__}: {error}"
        files = {
            path.relative_to(self.root).as_posix(): self.scrub(path.read_text(encoding="utf-8"))
            for path in sorted(self.root.rglob("*"))
            if path.is_file()
            and path.suffix != ".parquet"
            and (path not in before or path.read_bytes() != texts[path])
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


@contextmanager
def _installed(modules: Any, resolver: Any = None, exporter: Any = None) -> Iterator[None]:
    """Install ``resolver`` and ``exporter`` (``None`` removes one); put the previous back."""
    previous_resolver = modules.support.install_source_resolver(resolver)
    previous_exporter = modules.cli.install_parquet_exporter(exporter)
    try:
        yield
    finally:
        modules.support.install_source_resolver(previous_resolver)
        modules.cli.install_parquet_exporter(previous_exporter)


# Providers, in the classes of ``model``: neutral examples of what a deployment registers.


def deployed_motherduck(model: Any) -> Any:
    """A deployment's MotherDuck provider: the Lite quotas, some evidence verified."""
    capability, evidence, quota = model.Capability, model.Evidence, model.Quota
    pricing = "https://example.org/motherduck/pricing"
    return model.Provider(
        provider_id="motherduck",
        supplier="MotherDuck",
        service="MotherDuck serverless DuckDB (database example_db)",
        plan="Lite (an example deployment)",
        env_file=".env.motherduck",
        capabilities={
            capability.RELATIONAL_SQL: evidence.VERIFIED,
            capability.TRANSACTIONS: evidence.VERIFIED,
            capability.COLUMNAR_ANALYTICS: evidence.VERIFIED,
            capability.JSON_DOCUMENTS: evidence.VERIFIED,
            capability.VECTOR_STORAGE: evidence.DOCUMENTED,
            capability.VECTOR_SIMILARITY: evidence.DOCUMENTED,
            capability.HYBRID_EXECUTION: evidence.VERIFIED,
            capability.ICEBERG_TABLES: evidence.DOCUMENTED,
            capability.DOCUMENT_STORE: evidence.UNSUPPORTED,
        },
        quotas=(
            quota(
                "storage",
                10 * model.GB,
                "bytes",
                "month-average",
                "organization",
                pricing,
                "10 GB included on Lite.",
            ),
            quota("compute", 10, "cu-hours", "month", "organization", pricing),
            quota("users", 3, "users", "instant", "organization", pricing),
            quota("service-accounts", 2, "accounts", "instant", "organization", pricing),
        ),
        spending_guard="An example guard: no payment method.",
        docs="https://example.org/docs/motherduck.html",
        category="analytical",
        engine="duckdb",
        status=model.ProviderStatus.OPERATIONAL,
        auth="An access token in the connection configuration",
        credential_references=("MOTHERDUCK_TOKEN",),
    )


def example_store(model: Any) -> Any:
    """Another provider with a quota: its assessments never reach a MotherDuck report."""
    return model.Provider(
        provider_id="example-store",
        supplier="Example Supplier",
        service="Example Object Storage",
        plan="Free",
        env_file=None,
        capabilities={model.Capability.OBJECT_STORAGE: model.Evidence.DOCUMENTED},
        quotas=(
            model.Quota(
                "storage", 10 * model.GB, "bytes", "month", "account", "https://example.org/pricing"
            ),
        ),
        spending_guard="",
        docs="https://example.org/docs/storage.html",
        category="object-storage",
        engine="s3",
        status=model.ProviderStatus.OPERATIONAL,
    )


def providers(model: Any) -> dict[str, Any]:
    made = (deployed_motherduck(model), example_store(model))
    return {item.provider_id: item for item in made}


ROWS: tuple[tuple[Any, ...], ...] = (
    ("AAA", "A", 2020, 1.5, True, date(2020, 12, 31), datetime(2026, 1, 2, 3, 4, 5)),
    ("AAA", "A", 2021, None, False, date(2021, 12, 31), datetime(2026, 1, 2, 3, 4, 5)),
    ("AAA", "B", 2020, -0.25, None, None, datetime(2026, 1, 2, 3, 4, 6)),
    ("BBB", "A", 2020, 1e-9, True, date(2020, 6, 30), None),
    ("BBB", "B", 2021, 12345.678, False, date(2021, 1, 1), datetime(2026, 1, 3)),
)


def _source(modules: Any, **changes: Any) -> Any:
    arguments: dict[str, Any] = {
        "dataset_id": DATASET,
        "name": "observations",
        "columns": (
            ("geo", "VARCHAR"),
            ("sector", "VARCHAR"),
            ("year", "SMALLINT"),
            ("value", "DOUBLE"),
            ("flagged", "BOOLEAN"),
            ("observed", "DATE"),
            ("loaded_at", "TIMESTAMP"),
        ),
        "keys": ("geo", "sector", "year"),
        "catalog_sha256": CATALOG,
        "parquet_sha256": PARQUET,
        "rows": ROWS,
        **changes,
    }
    return modules.tables.SourceTable(**arguments)


# The MotherDuck CLI: help, settings, connection, probes, inspection, quotas and queries.


def motherduck_cli(modules: Any, root: Path, register: Callable[[Any], None]) -> dict[str, Any]:
    """Every MotherDuck command, its refusals and its sanitised errors."""
    register(providers(modules.model))
    cases: dict[str, Any] = {}
    index = 0
    runs: list[_Run] = []
    pins = ["--dataset", DATASET, "--catalog", CATALOG, "--parquet", PARQUET]
    cached = [*pins, "--cache-root", "cache"]
    source = _source(modules)
    later = CLOCK.replace(tzinfo=UTC)

    def run(**options: Any) -> _Run:
        nonlocal index
        index += 1
        context = _Run(modules, root / f"motherduck-{index}", **options)
        runs.append(context)
        return context

    def once(argv: list[str], **options: Any) -> dict[str, Any]:
        environ = options.pop("environ", None)
        default_engines = options.pop("default_engines", False)
        return run(**options).command(argv, environ=environ, default_engines=default_engines)

    def resolved(context: _Run, result: Any = None, exporter: Any = None) -> Any:
        found = (source, 4096) if result is None else result
        return _installed(modules, _Resolver(context.log, context.root, found), exporter)

    try:
        cases["help"] = once(["--help"])
        cases["query help"] = once(["query", "--help"])
        cases["publish help"] = once(["publish", "--help"])
        cases["no command"] = once([])
        cases["an unknown policy"] = once(["query", "--sql", "SELECT 1", "--policy", "cloud"])
        cases["query without --sql"] = once(["query"])
        cases["an abbreviated option"] = once(["query", "--sq", "SELECT 1"])
        cases["an abbreviated command option"] = once(["connect", "--create"])
        cases["--max-rows not a number"] = once(["query", "--sql", "SELECT 1", "--max-rows", "x"])
        cases["publish without pins"] = once(["publish", "--apply"])

        cases["check"] = once(["check"])
        cases["check, no organisation and a URI"] = once(
            ["check"],
            files=_settings(MOTHERDUCK_ORGANIZATION=None, MOTHERDUCK_URI="md:example_db"),
        )
        cases["check, token missing"] = once(["check"], files=_settings(MOTHERDUCK_TOKEN=None))
        cases["check, everything invalid"] = once(
            ["check"],
            files=_settings(
                MOTHERDUCK_TOKEN="not-a-token",
                MOTHERDUCK_ORGANIZATION="no spaces allowed",
                MOTHERDUCK_DATABASE="my_db",
                MOTHERDUCK_SCHEMA="information_schema",
                MOTHERDUCK_URI="md:example_db?motherduck_token=x",
            ),
        )
        cases["check, a token expiring in three days"] = once(
            ["check"], files=_settings(MOTHERDUCK_TOKEN=_token(later + timedelta(days=3)))
        )
        cases["check, a token expiring in sixty days"] = once(
            ["check"], files=_settings(MOTHERDUCK_TOKEN=_token(later + timedelta(days=60)))
        )
        cases["check, a token without an expiry claim"] = once(
            ["check"], files=_settings(MOTHERDUCK_TOKEN=_token(None))
        )
        cases["check, settings from the environment"] = once(
            ["check"],
            files={},
            environ={"MOTHERDUCK_TOKEN": TOKEN, "MOTHERDUCK_DATABASE": DATABASE},
        )

        cases["connect"] = once(["connect"])
        cases["connect, token missing"] = once(["connect"], files=_settings(MOTHERDUCK_TOKEN=None))
        context = run(database_exists=False)
        cases["connect, no database, then --create-database twice"] = [
            context.command(["connect"]),
            context.command(["connect", "--create-database"]),
            context.command(["connect", "--create-database"]),
        ]
        context = run(files=_settings(MOTHERDUCK_SCHEMA="analytics"))
        cases["connect, no schema, then --create-database"] = [
            context.command(["connect"]),
            context.command(["connect", "--create-database"]),
        ]
        cases["connect, another account"] = once(
            ["connect"], files=_settings(MOTHERDUCK_ORGANIZATION="someone_else")
        )
        context = run(files=_settings(MOTHERDUCK_ORGANIZATION="example-org"))
        context.service.run(
            "UPDATE md_information_schema.main.account SET org_name = 'example-org'"
        )
        cases["connect, the organisation's name"] = context.command(["connect"])
        cases["connect, no organisation"] = once(
            ["connect"], files=_settings(MOTHERDUCK_ORGANIZATION=None)
        )
        context = run()
        context.service.run("UPDATE md_information_schema.main.account SET plan = 'business'")
        cases["connect, a business plan"] = context.command(["connect"])
        context = run()
        context.service.run("DROP TABLE md_information_schema.main.databases")
        cases["connect, a catalogue error"] = context.command(["connect"])

        cases["capabilities"] = once(["capabilities", "--output", "out/capabilities.json"])
        context = run()
        context.service.saas = False
        cases["capabilities, a remote session reads local files"] = context.command(
            ["capabilities"]
        )
        context = run()
        context.service.failures["array_cosine_similarity("] = PermissionException("refused")
        cases["capabilities, a refused similarity query"] = context.command(["capabilities"])
        context = run()
        context.service.run("UPDATE md_information_schema.main.account SET plan = 'free_trial'")
        cases["capabilities, a trial plan"] = context.command(["capabilities"])
        context = run()
        register({})
        try:
            cases["capabilities, provider not registered"] = context.command(["capabilities"])
        finally:
            register(providers(modules.model))

        cases["inspect, nothing published"] = once(["inspect"])
        cases["quota"] = once(["quota", "--output", "out/quota.json"])
        context = run()
        plan_message = Error("MDExternalException: Query History is not available on your plan.")
        context.service.failures["compute_usage"] = plan_message
        context.service.failures["query_history"] = plan_message
        cases["quota, history not on the plan"] = context.command(["quota"])
        context = run()
        context.service.failures["md_user_info("] = IOException("example: connection reset")
        context.service.failures["storage_info"] = PermissionException("refused")
        cases["quota, account and storage unreadable"] = context.command(["quota"])
        cases["quota, a token expiring in three days"] = once(
            ["quota"], files=_settings(MOTHERDUCK_TOKEN=_token(later + timedelta(days=3)))
        )
        context = run()
        register({})
        try:
            cases["quota, provider not registered"] = context.command(["quota"])
        finally:
            register(providers(modules.model))

        context = run(files=_settings(MOTHERDUCK_TOKEN=None))
        with resolved(context):
            cases["publish, preview without a token"] = [
                context.command(["publish", *cached]),
                context.command(["publish", *pins]),
                context.command(["publish", *pins, "--backend", "r2", "--receipt", "x.json"]),
            ]
        context = run(files=_settings(MOTHERDUCK_DATABASE="my_db"))
        with resolved(context):
            cases["publish, preview with a reserved database"] = context.command(
                ["publish", *cached]
            )
        context = run(files=_settings(MOTHERDUCK_TOKEN=None))
        with resolved(context):
            cases["publish --apply without a token"] = context.command(
                ["publish", *cached, "--apply"]
            )
        context = run()
        refused = modules.tables.PublicationError("Expected a complete SHA-256.")
        with resolved(context, refused):
            cases["publish, a refused pin"] = context.command(["publish", *cached, "--apply"])
        context = run()
        missing = modules.errors.ConfigurationError(
            "Archive settings are missing.", missing=("DPL_CURATED_BUCKET",)
        )
        with resolved(context, missing):
            cases["publish, archive settings missing"] = context.command(["publish", *cached])
        context = run()
        with _installed(modules):
            cases["publish, no resolver installed"] = context.command(["publish", *cached])
        context = run()
        duplicates = _source(modules, rows=(ROWS[0], ROWS[0]))
        with resolved(context, (duplicates, 4096)):
            cases["publish, duplicate keys"] = context.command(["publish", *cached])
        context = run()
        columns = [*source.columns]
        columns[3] = ("value", "DECIMAL(9,2)")
        unmapped = _source(modules, columns=tuple(columns))
        with resolved(context, (unmapped, 4096)):
            cases["publish, a column without a mapping"] = context.command(["publish", *cached])

        context = run()
        receipt = ["publish", *cached, "--apply", "--receipt", "out/receipt.json"]
        with resolved(context):
            cases["publish --apply, again, reconcile, inspect, compare"] = [
                context.command(receipt),
                context.command(["publish", *cached, "--apply"]),
                context.command(["reconcile", *cached, "--output", "out/reconcile.json"]),
                context.command(["inspect", "--output", "out/inspect.json"]),
                context.command(["compare", *cached, "--output", "out/compare.json"]),
            ]
        context = run()
        with resolved(context):
            first = context.command(["publish", *cached, "--apply"])
            context.service.run(f'DELETE FROM {DATABASE}.main."dpl_publications"')
            cases["publish --apply, interrupted, then recovered"] = [
                first,
                context.command(["reconcile", *cached]),
                context.command(["publish", *cached, "--apply"]),
            ]
        context = run()
        context.service.run(
            "UPDATE md_information_schema.main.storage_info SET active_bytes = ?",
            [int(9.7 * 1024**3)],
        )
        with resolved(context):
            cases["publish --apply, the quota gate, then essential"] = [
                context.command(["publish", *cached, "--apply"]),
                context.command(["publish", *cached, "--apply", "--essential"]),
            ]
        context = run()
        with resolved(context, (source, 64 * 1024 * 1024 + 1)):
            cases["publish --apply, a large table"] = context.command(
                ["publish", *cached, "--apply", "--essential"]
            )
        context = run()
        context.service.run("UPDATE md_information_schema.main.account SET plan = 'business'")
        with resolved(context):
            cases["publish --apply, a business plan"] = context.command(
                ["publish", *cached, "--apply"]
            )
        context = run()
        context.service.failures['CREATE TABLE "example_db"."main"."observations__'] = (
            PermissionException("refused")
        )
        with resolved(context):
            cases["publish --apply, the table refused"] = context.command(
                ["publish", *cached, "--apply"]
            )
        context = run()
        with resolved(context):
            published = context.command(["publish", *cached, "--apply"])
            context.service.run(
                f'UPDATE {DATABASE}.main."{TABLE}" SET value = value + 1 WHERE geo = ?', ["AAA"]
            )
            cases["reconcile, changed content"] = [
                published,
                context.command(["reconcile", *cached]),
            ]
        context = run()
        with resolved(context):
            published = context.command(["publish", *cached, "--apply"])
            context.service.run(
                f'UPDATE {DATABASE}.main."dpl_publications" SET content_sha256 = ?', ["f" * 64]
            )
            cases["reconcile and publish, the ledger differs"] = [
                published,
                context.command(["reconcile", *cached]),
                context.command(["publish", *cached, "--apply"]),
            ]
        context = run()
        with resolved(context):
            cases["reconcile and compare, nothing accepted"] = [
                context.command(["reconcile", *cached]),
                context.command(["compare", *cached]),
            ]
        context = run()
        with resolved(context):
            published = context.command(["publish", *cached, "--apply"])
            context.service.run(
                f'UPDATE {DATABASE}.main."{TABLE}" SET value = 0 WHERE geo = ? AND year = ?',
                ["BBB", 2021],
            )
            cases["compare, the aggregates differ"] = [
                published,
                context.command(["compare", *cached]),
            ]
        context = run()
        with resolved(context):
            published = context.command(["publish", *cached, "--apply"])
            context.service.run(
                f"UPDATE {DATABASE}.main.\"{TABLE}\" SET sector = 'Z' WHERE geo = ? AND year = ?",
                ["BBB", 2021],
            )
            cases["compare, the join loses a row"] = [
                published,
                context.command(["compare", *cached]),
            ]
        context = run()
        no_numbers = _source(
            modules,
            columns=(("geo", "VARCHAR"), ("sector", "VARCHAR"), ("year", "VARCHAR")),
            rows=(("AAA", "A", "2020"), ("BBB", "B", "2021")),
        )
        with resolved(context, (no_numbers, 1024)):
            cases["compare, nothing numeric"] = [
                context.command(["publish", *cached, "--apply"]),
                context.command(["compare", *cached]),
            ]

        tokenless = _settings(MOTHERDUCK_TOKEN=None)
        cases["query, local"] = once(
            ["query", "--sql", "SELECT i FROM range(10) t(i) WHERE i >= ?", "--params", "[7]"],
            files=tokenless,
        )
        cases["query, local, bounded and explained, to a file"] = once(
            [
                "query",
                "--sql",
                "SELECT i, i * 0.5 AS half, 'x' || i AS label FROM range(5) t(i) ORDER BY i",
                "--max-rows",
                "2",
                "--explain",
                "--output",
                "out/query.json",
            ],
            files=tokenless,
        )
        cases["query, local, every parameter type"] = once(
            [
                "query",
                "--sql",
                "SELECT ?, ?, ?, ?, ?",
                "--params",
                '["text", 1, 2.5, true, null]',
            ],
            files=tokenless,
        )
        context = run(files=tokenless)
        with resolved(context):
            cases["query, local, with pins"] = [
                context.command(
                    [
                        "query",
                        *pins,
                        "--sql",
                        "SELECT geo, count(*) FROM source GROUP BY 1 ORDER BY 1",
                    ]
                ),
                context.command(["query", *cached, "--sql", "SELECT count(*) FROM source"]),
            ]
        refusals = {
            "a MotherDuck reference": ["--sql", "SELECT * FROM 'md:example_db'"],
            "a write": ["--sql", "CREATE TABLE t AS SELECT 1"],
            "two statements": ["--sql", "SELECT 1; SELECT 2"],
            "params not JSON": ["--sql", "SELECT ?", "--params", "[1,"],
            "params an object": ["--sql", "SELECT ?", "--params", '{"a": 1}'],
            "params nested": ["--sql", "SELECT ?", "--params", "[[1]]"],
            "--max-rows 0": ["--sql", "SELECT 1", "--max-rows", "0"],
            "--max-rows too many": ["--sql", "SELECT 1", "--max-rows", "10001"],
            "some pins": ["--dataset", DATASET, "--sql", "SELECT 1"],
            "--accepted under the local policy": ["--accepted", DATASET, "--sql", "SELECT 1"],
            "a missing table": ["--sql", "SELECT * FROM missing_table"],
        }
        for name, arguments in refusals.items():
            cases[f"query, local, {name}"] = once(["query", *arguments], files=tokenless)
        cases["query, remote, token missing"] = once(
            ["query", "--policy", "remote", "--sql", "SELECT 1"], files=tokenless
        )
        cases["query, remote, pins"] = once(
            ["query", "--policy", "remote", *pins, "--sql", "SELECT 1"]
        )
        cases["query, remote, no table accepted"] = once(
            [
                "query",
                "--policy",
                "remote",
                "--accepted",
                DATASET,
                "--sql",
                "SELECT * FROM {accepted}",
            ]
        )
        cases["query, remote, --accepted without the marker"] = once(
            ["query", "--policy", "remote", "--accepted", DATASET, "--sql", "SELECT 1"]
        )
        context = run()
        with resolved(context, exporter=_Exporter(context.log)):
            cases["query, remote and hybrid, accepted"] = [
                context.command(["publish", *cached, "--apply"]),
                context.command(
                    [
                        "query",
                        "--policy",
                        "remote",
                        "--accepted",
                        DATASET,
                        "--sql",
                        "SELECT geo, sector, year FROM {accepted} ORDER BY 1, 2, 3",
                        "--max-rows",
                        "2",
                        "--explain",
                    ]
                ),
                context.command(
                    [
                        "query",
                        "--policy",
                        "hybrid",
                        *cached,
                        "--accepted",
                        DATASET,
                        "--sql",
                        "SELECT count(*) FROM source s JOIN {accepted} r USING (geo, sector, year)",
                        "--explain",
                    ]
                ),
                context.command(
                    [
                        "query",
                        "--policy",
                        "remote",
                        "--accepted",
                        DATASET,
                        "--sql",
                        "SELECT * FROM {accepted} WHERE year = ? ORDER BY 1, 2",
                        "--params",
                        "[2020]",
                        "--parquet-out",
                        "exports/observations.parquet",
                    ]
                ),
                context.command(
                    [
                        "query",
                        "--policy",
                        "remote",
                        "--sql",
                        f'DELETE FROM {DATABASE}.main."{TABLE}"',
                    ]
                ),
                context.command(
                    [
                        "query",
                        "--policy",
                        "remote",
                        "--sql",
                        "SELECT count(*) FROM read_csv('x.csv')",
                    ]
                ),
            ]
        context = run(files=tokenless)
        refusal = modules.tables.PublicationError(
            "The Parquet target already exists; it is never overwritten."
        )
        with _installed(modules, exporter=_Exporter(context.log, refusal)):
            cases["query --parquet-out, refused by the exporter"] = context.command(
                ["query", "--sql", "SELECT 1 AS one", "--parquet-out", "one.parquet"]
            )
        context = run(files=tokenless)
        with _installed(modules):
            cases["query --parquet-out, no exporter installed"] = context.command(
                ["query", "--sql", "SELECT 1 AS one", "--parquet-out", "one.parquet"]
            )

        def default(
            argv: list[str], *, duckdb: str = "recording", **options: Any
        ) -> dict[str, Any]:
            context = run(**options)

            def importer(name: str) -> Any:
                context.log.record("import_module", name)
                if duckdb == "missing":
                    raise ModuleNotFoundError(f"No module named {name!r}")
                return _DuckDB(context.log)

            with _patched((modules.engine, "import_module", importer)):
                return context.command(argv, default_engines=True)

        cases["default engines: query, local"] = default(
            ["query", "--sql", "SELECT 6 * 7 AS answer"], files=tokenless
        )
        cases["default engines: query, DuckDB missing"] = default(
            ["query", "--sql", "SELECT 1"], duckdb="missing", files=tokenless
        )
        for argv in (
            ["connect"],
            ["capabilities"],
            ["inspect"],
            ["quota"],
            ["query", "--policy", "remote", "--sql", "SELECT 1"],
            ["query", "--policy", "hybrid", "--sql", "SELECT 1"],
        ):
            cases[f"default engines: {' '.join(argv)}"] = default(argv)
        policy = modules.engine.Policy
        log = _Log()
        settings = modules.cli.resolve_motherduck(
            environ={"MOTHERDUCK_TOKEN": TOKEN, "MOTHERDUCK_DATABASE": DATABASE}
        )

        def engine(*arguments: Any) -> tuple[str, bool, bool]:
            made = modules.cli.default_engines(*arguments)
            return made.policy.value, made.read_only, made._connection is None

        for name, given in (
            ("local", (None, policy.LOCAL, True, True)),
            ("local with settings", (settings, policy.LOCAL, False, False)),
            ("remote without settings", (None, policy.REMOTE, True, False)),
            ("hybrid without settings", (None, policy.HYBRID, False, True)),
            ("remote", (settings, policy.REMOTE, False, True)),
            ("hybrid", (settings, policy.HYBRID, True, False)),
        ):
            log.add(f"{name}: {_outcome(partial(engine, *given))}")
        cases["default_engines"] = log.log
        with _installed(modules):
            unexported = _outcome(
                partial(modules.cli.export_parquet, None, "SELECT 1", [], Path("out.parquet"))
            )
        cases["constants"] = {
            "__all__": list(modules.cli.__all__),
            "TOKEN_WARNING": str(modules.cli.TOKEN_WARNING),
            "MAX_ROWS": modules.cli.MAX_ROWS,
            "ACCEPTED": modules.cli.ACCEPTED,
            "QUERY_SOURCE": modules.cli.QUERY_SOURCE,
            "exit codes": [
                modules.cli.EXIT_CONFIGURATION,
                modules.cli.EXIT_DATABASE,
                modules.cli.EXIT_REJECTED,
            ],
            "export without an exporter": unexported,
        }
    finally:
        for context in runs:
            context.service.close()
    return cases


CLI_SCENARIOS: dict[str, Callable[[Any, Path, Callable[[Any], None]], dict[str, Any]]] = {
    "motherduck": motherduck_cli,
}


# Frozen from the lab: CLI_SCENARIOS at SOURCE_COMMIT.
CLI_FROZEN: dict[str, dict[str, Any]] = {
    "motherduck": {
        "help": {
            "argv": [
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab motherduck [-h] "
                    "{check,connect,capabilities,inspect,quota,publish,reconcile,compare,query}"
                    " ..."
                ),
                "",
                "positional arguments:",
                "  {check,connect,capabilities,inspect,quota,publish,reconcile,compare,query}",
                "    check               Validate settings; no connection.",
                "    connect             Connect (SaaS mode) and report the account.",
                "    capabilities        Documented versus verified capabilities.",
                "    inspect             Tables and accepted publications.",
                "    quota               Lite consumption that SQL exposes.",
                "    publish             Preview or publish one pinned Parquet table.",
                "    reconcile           Re-reconcile an accepted table (read-only).",
                "    compare             Run one aggregate under each policy.",
                "    query               Run one read-only SELECT under an explicit policy.",
                "",
                "options:",
                "  -h, --help            show this help message and exit",
            ],
        },
        "query help": {
            "argv": [
                "query",
                "--help",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                (
                    "usage: data-platform-lab motherduck query [-h] --sql SQL [--params "
                    "PARAMS] [--policy {local,remote,hybrid}] [--max-rows MAX_ROWS] "
                    "[--explain] [--parquet-out PARQUET_OUT] [--accepted DATASET_ID] "
                    "[--dataset DATASET] [--catalog CATALOG] [--parquet PARQUET] [--backend "
                    "{r2,cache}] [--cache-root CACHE_ROOT] [--output OUTPUT]"
                ),
                "",
                "options:",
                "  -h, --help            show this help message and exit",
                "  --sql SQL",
                "  --params PARAMS       JSON array of parameters for ? markers.",
                "  --policy {local,remote,hybrid}",
                "  --max-rows MAX_ROWS   Rows printed (1-10000).",
                "  --explain             Report where operators run.",
                "  --parquet-out PARQUET_OUT",
                "                        Write the full result as verified Parquet.",
                "  --accepted DATASET_ID",
                "                        Replace {accepted} with its accepted table.",
                "  --dataset DATASET     Pinned source, registered locally as 'source'.",
                "  --catalog CATALOG",
                "  --parquet PARQUET",
                "  --backend {r2,cache}",
                "  --cache-root CACHE_ROOT",
                "  --output OUTPUT",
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
                    "usage: data-platform-lab motherduck publish [-h] --dataset DATASET "
                    "--catalog CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--receipt RECEIPT]"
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
                    "usage: data-platform-lab motherduck [-h] "
                    "{check,connect,capabilities,inspect,quota,publish,reconcile,compare,query}"
                    " ..."
                ),
                (
                    "data-platform-lab motherduck: error: the following arguments are "
                    "required: command"
                ),
            ],
        },
        "an unknown policy": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--policy",
                "cloud",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab motherduck query [-h] --sql SQL [--params "
                    "PARAMS] [--policy {local,remote,hybrid}] [--max-rows MAX_ROWS] "
                    "[--explain] [--parquet-out PARQUET_OUT] [--accepted DATASET_ID] "
                    "[--dataset DATASET] [--catalog CATALOG] [--parquet PARQUET] [--backend "
                    "{r2,cache}] [--cache-root CACHE_ROOT] [--output OUTPUT]"
                ),
                (
                    "data-platform-lab motherduck query: error: argument --policy: invalid "
                    "choice: 'cloud' (choose from local, remote, hybrid)"
                ),
            ],
        },
        "query without --sql": {
            "argv": [
                "query",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab motherduck query [-h] --sql SQL [--params "
                    "PARAMS] [--policy {local,remote,hybrid}] [--max-rows MAX_ROWS] "
                    "[--explain] [--parquet-out PARQUET_OUT] [--accepted DATASET_ID] "
                    "[--dataset DATASET] [--catalog CATALOG] [--parquet PARQUET] [--backend "
                    "{r2,cache}] [--cache-root CACHE_ROOT] [--output OUTPUT]"
                ),
                (
                    "data-platform-lab motherduck query: error: the following arguments are "
                    "required: --sql"
                ),
            ],
        },
        "an abbreviated option": {
            "argv": [
                "query",
                "--sq",
                "SELECT 1",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                "local#1.sql('SELECT 1', None)",
                "local#1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "policy": "local",',
                '  "rows": [',
                "    [",
                "      1",
                "    ]",
                "  ],",
                '  "rows_returned": 1,',
                '  "status": "queried",',
                '  "truncated": false',
                "}",
            ],
        },
        "an abbreviated command option": {
            "argv": [
                "connect",
                "--create",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', "
                    "with_database=False, read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=False)"
                ),
                "  -> hybrid#2",
                "remote#1: connected",
                "remote#1.execute('SELECT 1', [])",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT name FROM md_information_schema.databases ORDER "
                    "BY name', [])"
                ),
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                (
                    "remote#1.execute('SELECT count(*) FROM information_schema.schemata WHERE "
                    "catalog_name = ? AND schema_name = ?', ['example_db', 'main'])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "account": {',
                '    "organization_match": "user-name",',
                '    "plan": "free",',
                '    "plan_is_lite": true,',
                '    "region": "example-region-1"',
                "  },",
                '  "database": "example_db",',
                '  "database_created": false,',
                '  "database_existed": true,',
                '  "databases": [',
                '    "example_db"',
                "  ],",
                '  "duckdb": "v0.0.0-example",',
                '  "motherduck_extension": "v0.0.0-example-extension",',
                '  "organization": "example_user",',
                '  "provider": "motherduck",',
                '  "round_trip_ms": 4.5,',
                '  "saas_mode": true,',
                '  "schema": "main",',
                '  "schema_existed": true,',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "connected",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "unknown"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "--max-rows not a number": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--max-rows",
                "x",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab motherduck query [-h] --sql SQL [--params "
                    "PARAMS] [--policy {local,remote,hybrid}] [--max-rows MAX_ROWS] "
                    "[--explain] [--parquet-out PARQUET_OUT] [--accepted DATASET_ID] "
                    "[--dataset DATASET] [--catalog CATALOG] [--parquet PARQUET] [--backend "
                    "{r2,cache}] [--cache-root CACHE_ROOT] [--output OUTPUT]"
                ),
                (
                    "data-platform-lab motherduck query: error: argument --max-rows: invalid "
                    "int value: 'x'"
                ),
            ],
        },
        "publish without pins": {
            "argv": [
                "publish",
                "--apply",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [],
            "stderr": [
                (
                    "usage: data-platform-lab motherduck publish [-h] --dataset DATASET "
                    "--catalog CATALOG --parquet PARQUET [--backend {r2,cache}] [--cache-root "
                    "CACHE_ROOT] [--apply] [--essential] [--receipt RECEIPT]"
                ),
                (
                    "data-platform-lab motherduck publish: error: the following arguments are "
                    "required: --dataset, --catalog, --parquet"
                ),
            ],
        },
        "check": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "organization": "example_user",',
                '  "provider": "motherduck",',
                '  "schema": "main",',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "valid",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "unknown"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "check, no organisation and a URI": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "organization": null,',
                '  "provider": "motherduck",',
                '  "schema": "main",',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck",',
                '    "MOTHERDUCK_URI": ".env.motherduck"',
                "  },",
                '  "status": "valid",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "unknown"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "check, token missing": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MotherDuck settings are incomplete, invalid or unsafe.", '
                    '"invalid": [], "missing": ["MOTHERDUCK_TOKEN"], "status": '
                    '"failed"}'
                ),
            ],
        },
        "check, everything invalid": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MotherDuck settings are incomplete, invalid or unsafe.", '
                    '"invalid": ["MOTHERDUCK_TOKEN", "MOTHERDUCK_DATABASE", '
                    '"MOTHERDUCK_SCHEMA", "MOTHERDUCK_ORGANIZATION", "MOTHERDUCK_URI"], '
                    '"missing": [], "status": "failed"}'
                ),
            ],
        },
        "check, a token expiring in three days": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "organization": "example_user",',
                '  "provider": "motherduck",',
                '  "schema": "main",',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "valid",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": "2026-12-10T12:00:00+00:00",',
                '    "status": "expires"',
                "  },",
                '  "warnings": [',
                '    "The token expires within 14 days; rotate it (docs/motherduck.md)."',
                "  ]",
                "}",
            ],
        },
        "check, a token expiring in sixty days": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "organization": "example_user",',
                '  "provider": "motherduck",',
                '  "schema": "main",',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "valid",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": "2027-02-05T12:00:00+00:00",',
                '    "status": "expires"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "check, a token without an expiry claim": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "organization": "example_user",',
                '  "provider": "motherduck",',
                '  "schema": "main",',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "valid",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "no-expiry-claim"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "check, settings from the environment": {
            "argv": [
                "check",
            ],
            "calls": [],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "organization": null,',
                '  "provider": "motherduck",',
                '  "schema": "main",',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": "process environment",',
                '    "MOTHERDUCK_TOKEN": "process environment"',
                "  },",
                '  "status": "valid",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "unknown"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "connect": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', "
                    "with_database=False, read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=False)"
                ),
                "  -> hybrid#2",
                "remote#1: connected",
                "remote#1.execute('SELECT 1', [])",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT name FROM md_information_schema.databases ORDER "
                    "BY name', [])"
                ),
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                (
                    "remote#1.execute('SELECT count(*) FROM information_schema.schemata WHERE "
                    "catalog_name = ? AND schema_name = ?', ['example_db', 'main'])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "account": {',
                '    "organization_match": "user-name",',
                '    "plan": "free",',
                '    "plan_is_lite": true,',
                '    "region": "example-region-1"',
                "  },",
                '  "database": "example_db",',
                '  "database_created": false,',
                '  "database_existed": true,',
                '  "databases": [',
                '    "example_db"',
                "  ],",
                '  "duckdb": "v0.0.0-example",',
                '  "motherduck_extension": "v0.0.0-example-extension",',
                '  "organization": "example_user",',
                '  "provider": "motherduck",',
                '  "round_trip_ms": 4.5,',
                '  "saas_mode": true,',
                '  "schema": "main",',
                '  "schema_existed": true,',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "connected",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "unknown"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "connect, token missing": {
            "argv": [
                "connect",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MotherDuck settings are incomplete, invalid or unsafe.", '
                    '"invalid": [], "missing": ["MOTHERDUCK_TOKEN"], "status": '
                    '"failed"}'
                ),
            ],
        },
        "connect, no database, then --create-database twice": [
            {
                "argv": [
                    "connect",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=False, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=False, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "remote#1: connected",
                    "remote#1.execute('SELECT 1', [])",
                    "remote#1.execute('SELECT version(), md_version()', [])",
                    (
                        "remote#1.execute('SELECT name FROM md_information_schema.databases "
                        "ORDER BY name', [])"
                    ),
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "The database does not exist; rerun with '
                        '--create-database to create it.", "status": "failed"}'
                    ),
                ],
            },
            {
                "argv": [
                    "connect",
                    "--create-database",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=False, read_only=False)"
                    ),
                    "  -> remote#3",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=False, read_only=False)"
                    ),
                    "  -> hybrid#4",
                    "remote#3: connected",
                    "remote#3.execute('SELECT 1', [])",
                    "remote#3.execute('SELECT version(), md_version()', [])",
                    (
                        "remote#3.execute('SELECT name FROM md_information_schema.databases "
                        "ORDER BY name', [])"
                    ),
                    "hybrid#4: connected",
                    (
                        "hybrid#4.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#3.execute('CREATE DATABASE IF NOT EXISTS \"example_db\"', [])",
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.schemata "
                        "WHERE catalog_name = ? AND schema_name = ?', ['example_db', 'main'])"
                    ),
                    "remote#3.close()",
                    "hybrid#4.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "account": {',
                    '    "organization_match": "user-name",',
                    '    "plan": "free",',
                    '    "plan_is_lite": true,',
                    '    "region": "example-region-1"',
                    "  },",
                    '  "database": "example_db",',
                    '  "database_created": true,',
                    '  "database_existed": false,',
                    '  "databases": [],',
                    '  "duckdb": "v0.0.0-example",',
                    '  "motherduck_extension": "v0.0.0-example-extension",',
                    '  "organization": "example_user",',
                    '  "provider": "motherduck",',
                    '  "round_trip_ms": 4.5,',
                    '  "saas_mode": true,',
                    '  "schema": "main",',
                    '  "schema_existed": true,',
                    '  "sources": {',
                    '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                    '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                    '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                    '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                    "  },",
                    '  "status": "connected",',
                    '  "token": "***",',
                    '  "token_expiry": {',
                    '    "expires_at": null,',
                    '    "status": "unknown"',
                    "  },",
                    '  "warnings": []',
                    "}",
                ],
            },
            {
                "argv": [
                    "connect",
                    "--create-database",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=False, read_only=False)"
                    ),
                    "  -> remote#5",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=False, read_only=False)"
                    ),
                    "  -> hybrid#6",
                    "remote#5: connected",
                    "remote#5.execute('SELECT 1', [])",
                    "remote#5.execute('SELECT version(), md_version()', [])",
                    (
                        "remote#5.execute('SELECT name FROM md_information_schema.databases "
                        "ORDER BY name', [])"
                    ),
                    "hybrid#6: connected",
                    (
                        "hybrid#6.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    (
                        "remote#5.execute('SELECT count(*) FROM information_schema.schemata "
                        "WHERE catalog_name = ? AND schema_name = ?', ['example_db', 'main'])"
                    ),
                    "remote#5.close()",
                    "hybrid#6.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "account": {',
                    '    "organization_match": "user-name",',
                    '    "plan": "free",',
                    '    "plan_is_lite": true,',
                    '    "region": "example-region-1"',
                    "  },",
                    '  "database": "example_db",',
                    '  "database_created": false,',
                    '  "database_existed": true,',
                    '  "databases": [',
                    '    "example_db"',
                    "  ],",
                    '  "duckdb": "v0.0.0-example",',
                    '  "motherduck_extension": "v0.0.0-example-extension",',
                    '  "organization": "example_user",',
                    '  "provider": "motherduck",',
                    '  "round_trip_ms": 4.5,',
                    '  "saas_mode": true,',
                    '  "schema": "main",',
                    '  "schema_existed": true,',
                    '  "sources": {',
                    '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                    '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                    '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                    '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                    "  },",
                    '  "status": "connected",',
                    '  "token": "***",',
                    '  "token_expiry": {',
                    '    "expires_at": null,',
                    '    "status": "unknown"',
                    "  },",
                    '  "warnings": []',
                    "}",
                ],
            },
        ],
        "connect, no schema, then --create-database": [
            {
                "argv": [
                    "connect",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'analytics', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=False, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'analytics', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=False, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "remote#1: connected",
                    "remote#1.execute('SELECT 1', [])",
                    "remote#1.execute('SELECT version(), md_version()', [])",
                    (
                        "remote#1.execute('SELECT name FROM md_information_schema.databases "
                        "ORDER BY name', [])"
                    ),
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.schemata "
                        "WHERE catalog_name = ? AND schema_name = ?', ['example_db', "
                        "'analytics'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "The schema does not exist; rerun with --create-database '
                        'to create it.", "status": "failed"}'
                    ),
                ],
            },
            {
                "argv": [
                    "connect",
                    "--create-database",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'analytics', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=False, read_only=False)"
                    ),
                    "  -> remote#3",
                    (
                        "engines(('example_db', 'analytics', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=False, read_only=False)"
                    ),
                    "  -> hybrid#4",
                    "remote#3: connected",
                    "remote#3.execute('SELECT 1', [])",
                    "remote#3.execute('SELECT version(), md_version()', [])",
                    (
                        "remote#3.execute('SELECT name FROM md_information_schema.databases "
                        "ORDER BY name', [])"
                    ),
                    "hybrid#4: connected",
                    (
                        "hybrid#4.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.schemata "
                        "WHERE catalog_name = ? AND schema_name = ?', ['example_db', "
                        "'analytics'])"
                    ),
                    (
                        "remote#3.execute('CREATE SCHEMA IF NOT EXISTS "
                        '"example_db"."analytics"\', [])'
                    ),
                    "remote#3.close()",
                    "hybrid#4.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "account": {',
                    '    "organization_match": "user-name",',
                    '    "plan": "free",',
                    '    "plan_is_lite": true,',
                    '    "region": "example-region-1"',
                    "  },",
                    '  "database": "example_db",',
                    '  "database_created": false,',
                    '  "database_existed": true,',
                    '  "databases": [',
                    '    "example_db"',
                    "  ],",
                    '  "duckdb": "v0.0.0-example",',
                    '  "motherduck_extension": "v0.0.0-example-extension",',
                    '  "organization": "example_user",',
                    '  "provider": "motherduck",',
                    '  "round_trip_ms": 4.5,',
                    '  "saas_mode": true,',
                    '  "schema": "analytics",',
                    '  "schema_existed": false,',
                    '  "sources": {',
                    '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                    '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                    '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                    '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                    "  },",
                    '  "status": "connected",',
                    '  "token": "***",',
                    '  "token_expiry": {',
                    '    "expires_at": null,',
                    '    "status": "unknown"',
                    "  },",
                    '  "warnings": []',
                    "}",
                ],
            },
        ],
        "connect, another account": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', "
                    "with_database=False, read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=False)"
                ),
                "  -> hybrid#2",
                "remote#1: connected",
                "remote#1.execute('SELECT 1', [])",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT name FROM md_information_schema.databases ORDER "
                    "BY name', [])"
                ),
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The token belongs to an account that '
                    'MOTHERDUCK_ORGANIZATION does not name.", "status": "failed"}'
                ),
            ],
        },
        "connect, the organisation's name": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', "
                    "with_database=False, read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=False)"
                ),
                "  -> hybrid#2",
                "remote#1: connected",
                "remote#1.execute('SELECT 1', [])",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT name FROM md_information_schema.databases ORDER "
                    "BY name', [])"
                ),
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                (
                    "remote#1.execute('SELECT count(*) FROM information_schema.schemata WHERE "
                    "catalog_name = ? AND schema_name = ?', ['example_db', 'main'])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "account": {',
                '    "organization_match": "organization-name",',
                '    "plan": "free",',
                '    "plan_is_lite": true,',
                '    "region": "example-region-1"',
                "  },",
                '  "database": "example_db",',
                '  "database_created": false,',
                '  "database_existed": true,',
                '  "databases": [',
                '    "example_db"',
                "  ],",
                '  "duckdb": "v0.0.0-example",',
                '  "motherduck_extension": "v0.0.0-example-extension",',
                '  "organization": "example-org",',
                '  "provider": "motherduck",',
                '  "round_trip_ms": 4.5,',
                '  "saas_mode": true,',
                '  "schema": "main",',
                '  "schema_existed": true,',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "connected",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "unknown"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "connect, no organisation": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', "
                    "with_database=False, read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=False)"
                ),
                "  -> hybrid#2",
                "remote#1: connected",
                "remote#1.execute('SELECT 1', [])",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT name FROM md_information_schema.databases ORDER "
                    "BY name', [])"
                ),
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                (
                    "remote#1.execute('SELECT count(*) FROM information_schema.schemata WHERE "
                    "catalog_name = ? AND schema_name = ?', ['example_db', 'main'])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "account": {',
                '    "organization_match": "not-configured",',
                '    "plan": "free",',
                '    "plan_is_lite": true,',
                '    "region": "example-region-1"',
                "  },",
                '  "database": "example_db",',
                '  "database_created": false,',
                '  "database_existed": true,',
                '  "databases": [',
                '    "example_db"',
                "  ],",
                '  "duckdb": "v0.0.0-example",',
                '  "motherduck_extension": "v0.0.0-example-extension",',
                '  "organization": null,',
                '  "provider": "motherduck",',
                '  "round_trip_ms": 4.5,',
                '  "saas_mode": true,',
                '  "schema": "main",',
                '  "schema_existed": true,',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "connected",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "unknown"',
                "  },",
                '  "warnings": []',
                "}",
            ],
        },
        "connect, a business plan": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', "
                    "with_database=False, read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=False)"
                ),
                "  -> hybrid#2",
                "remote#1: connected",
                "remote#1.execute('SELECT 1', [])",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT name FROM md_information_schema.databases ORDER "
                    "BY name', [])"
                ),
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                (
                    "remote#1.execute('SELECT count(*) FROM information_schema.schemata WHERE "
                    "catalog_name = ? AND schema_name = ?', ['example_db', 'main'])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "account": {',
                '    "organization_match": "user-name",',
                '    "plan": "business",',
                '    "plan_is_lite": false,',
                '    "region": "example-region-1"',
                "  },",
                '  "database": "example_db",',
                '  "database_created": false,',
                '  "database_existed": true,',
                '  "databases": [',
                '    "example_db"',
                "  ],",
                '  "duckdb": "v0.0.0-example",',
                '  "motherduck_extension": "v0.0.0-example-extension",',
                '  "organization": "example_user",',
                '  "provider": "motherduck",',
                '  "round_trip_ms": 4.5,',
                '  "saas_mode": true,',
                '  "schema": "main",',
                '  "schema_existed": true,',
                '  "sources": {',
                '    "MOTHERDUCK_DATABASE": ".env.motherduck",',
                '    "MOTHERDUCK_ORGANIZATION": ".env.motherduck",',
                '    "MOTHERDUCK_SCHEMA": ".env.motherduck",',
                '    "MOTHERDUCK_TOKEN": ".env.motherduck"',
                "  },",
                '  "status": "connected",',
                '  "token": "***",',
                '  "token_expiry": {',
                '    "expires_at": null,',
                '    "status": "unknown"',
                "  },",
                '  "warnings": [',
                '    "The organisation is not on the Lite plan; hosted writes are refused."',
                "  ]",
                "}",
            ],
        },
        "connect, a catalogue error": {
            "argv": [
                "connect",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', "
                    "with_database=False, read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=False)"
                ),
                "  -> hybrid#2",
                "remote#1: connected",
                "remote#1.execute('SELECT 1', [])",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT name FROM md_information_schema.databases ORDER "
                    "BY name', [])"
                ),
                "remote#1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "query failed under the remote policy: a catalog object is '
                    'missing or already exists (CatalogException).", "kind": '
                    '"CatalogException", "policy": "remote", "status": "failed"}'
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
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', with_database=True, "
                    "read_only=False)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1: connected",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT count(*) FROM md_information_schema.databases "
                    "WHERE name = ?', ['example_db'])"
                ),
                (
                    'remote#1.execute("SELECT count(*) FROM '
                    "read_csv('dpl-saas-mode-probe.csv')\", [])"
                ),
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_documents" (id INTEGER, doc JSON)\', '
                    "[])"
                ),
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_documents" VALUES (1, ?), (2, ?)\', '
                    '[\'{"kind": "gdp", "tags": [1, 2, 3], "nested": {"value": '
                    '7.5}}\', \'{"kind": "cpi", "tags": []}\'])'
                ),
                (
                    "remote#1.execute('SELECT id, json_extract_string(doc, \\'$.kind\\'), "
                    "CAST(json_extract(doc, \\'$.nested.value\\') AS DOUBLE), "
                    "json_array_length(doc, \\'$.tags\\') FROM "
                    '"example_db"."main"."dpl_probe_documents" ORDER BY id\', [])'
                ),
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_events" (id INTEGER, step INTEGER)\', '
                    "[])"
                ),
                "hybrid#2.execute('BEGIN TRANSACTION', [])",
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_events" VALUES (1, 1)\', [])'
                ),
                "hybrid#2.execute('ROLLBACK', [])",
                "hybrid#2.execute('BEGIN TRANSACTION', [])",
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_events" VALUES (2, 1), (3, 2)\', [])'
                ),
                "hybrid#2.execute('COMMIT', [])",
                (
                    "remote#1.execute('SELECT id FROM "
                    '"example_db"."main"."dpl_probe_events" ORDER BY id\', [])'
                ),
                (
                    "remote#1.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_facts" AS SELECT i AS id, i % 7 AS '
                    "grp, CAST(i AS DOUBLE) / 4 AS amount FROM range(100000) t(i)', [])"
                ),
                (
                    "remote#1.execute('SELECT grp, count(*), sum(id) FROM "
                    '"example_db"."main"."dpl_probe_facts" GROUP BY grp ORDER BY grp\', '
                    "[])"
                ),
                (
                    "remote#1.execute('EXPLAIN SELECT grp, count(*), sum(id) FROM "
                    '"example_db"."main"."dpl_probe_facts" GROUP BY grp ORDER BY grp\', '
                    "[])"
                ),
                "hybrid#2.register('__dpl_local_ids', <Arrow table (id int64), 100 rows>)",
                (
                    "hybrid#2.execute('SELECT count(*) FROM __dpl_local_ids l JOIN "
                    '"example_db"."main"."dpl_probe_facts" f USING (id)\', [])'
                ),
                (
                    "hybrid#2.execute('EXPLAIN SELECT count(*) FROM __dpl_local_ids l JOIN "
                    '"example_db"."main"."dpl_probe_facts" f USING (id)\', [])'
                ),
                "hybrid#2.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8)",
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_vectors" (id INTEGER, embedding '
                    "DOUBLE[8])', [])"
                ),
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_vectors" VALUES (?, ?), (?, ?), (?, '
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?)', <7311 "
                    "characters, sha256 "
                    "bb8cfd42ec7bd7577fde5a9eb6fc19bf6278deac25286aaab5beb13f6f9ef17e>)"
                ),
                (
                    "remote#1.execute('SELECT id, embedding FROM "
                    '"example_db"."main"."dpl_probe_vectors"\', [])'
                ),
                (
                    "remote#1.execute('SELECT id, array_cosine_similarity(embedding, CAST(? AS "
                    'DOUBLE[8])) AS score FROM "example_db"."main"."dpl_probe_vectors" '
                    "ORDER BY score DESC, id LIMIT 5', [[-0.693359375, -0.1611328125, "
                    "-0.134765625, 0.8837890625, -0.775390625, -0.73046875, 0.849609375, "
                    "-0.7587890625]])"
                ),
                (
                    'hybrid#2.execute("SELECT extension_name, installed, loaded FROM '
                    "duckdb_extensions() WHERE extension_name IN ('iceberg', 'ducklake') ORDER "
                    'BY extension_name", [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_events"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_facts"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_vectors"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_documents"\', [])'
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "account": {',
                '    "organization_match": "user-name",',
                '    "plan": "free",',
                '    "plan_is_lite": true,',
                '    "region": "example-region-1"',
                "  },",
                '  "capabilities": {',
                '    "columnar-analytics": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "document-store": {',
                '      "documented": "unsupported",',
                '      "probe": "skipped"',
                "    },",
                '    "hybrid-execution": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "iceberg-tables": {',
                '      "documented": "documented",',
                '      "probe": "skipped"',
                "    },",
                '    "json-documents": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "relational-sql": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "transactions": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "documented",',
                '      "probe": "verified"',
                "    },",
                '    "vector-storage": {',
                '      "documented": "documented",',
                '      "probe": "verified"',
                "    }",
                "  },",
                '  "investigations": {',
                '    "client_lakehouse_extensions": {',
                '      "ducklake": {',
                '        "installed": false,',
                '        "loaded": false',
                "      },",
                '      "iceberg": {',
                '        "installed": false,',
                '        "loaded": false',
                "      }",
                "    },",
                (
                    '    "ducklake": "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not '
                    'provisioned",'
                ),
                (
                    '    "iceberg": "documented (iceberg_scan, REST catalogues); no R2 '
                    'secret in MotherDuck"'
                ),
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "the MotherDuck catalogue lists the configured database",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "server-catalogue",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                (
                    '      "detail": "the local policy refused a MotherDuck attach before '
                    'execution",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "local-policy-guard",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                '      "detail": "SaaS mode refused a local file read (PermissionException)",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "remote-saas-isolation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                (
                    '      "detail": "JSON documents stored in a MotherDuck table and '
                    'queried by path",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "json-column",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "a rollback left nothing; a two-row commit was visible '
                    'to another session",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "rollback-and-commit",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "columnar-analytics",',
                (
                    '      "detail": "grouped aggregate over 100,000 rows; remote '
                    'operators: Download Sink, Hash Group By, Seq Scan",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "grouped-aggregate",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                (
                    '      "detail": "a local Arrow table joined a MotherDuck table (100 '
                    'rows; plan: local and remote)",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "local-remote-join",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-storage",',
                '      "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "double-arrays",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                '      "detail": "array_cosine_similarity top-5 matches Python to 1e-9",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "array-cosine",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "provider": "motherduck",',
                '  "server": {',
                '    "duckdb": "v0.0.0-example",',
                '    "motherduck_extension": "v0.0.0-example-extension"',
                "  }",
                "}",
            ],
            "files": {
                "out/capabilities.json": [
                    "{",
                    '  "account": {',
                    '    "organization_match": "user-name",',
                    '    "plan": "free",',
                    '    "plan_is_lite": true,',
                    '    "region": "example-region-1"',
                    "  },",
                    '  "capabilities": {',
                    '    "columnar-analytics": {',
                    '      "documented": "verified",',
                    '      "probe": "verified"',
                    "    },",
                    '    "document-store": {',
                    '      "documented": "unsupported",',
                    '      "probe": "skipped"',
                    "    },",
                    '    "hybrid-execution": {',
                    '      "documented": "verified",',
                    '      "probe": "verified"',
                    "    },",
                    '    "iceberg-tables": {',
                    '      "documented": "documented",',
                    '      "probe": "skipped"',
                    "    },",
                    '    "json-documents": {',
                    '      "documented": "verified",',
                    '      "probe": "verified"',
                    "    },",
                    '    "relational-sql": {',
                    '      "documented": "verified",',
                    '      "probe": "verified"',
                    "    },",
                    '    "transactions": {',
                    '      "documented": "verified",',
                    '      "probe": "verified"',
                    "    },",
                    '    "vector-similarity": {',
                    '      "documented": "documented",',
                    '      "probe": "verified"',
                    "    },",
                    '    "vector-storage": {',
                    '      "documented": "documented",',
                    '      "probe": "verified"',
                    "    }",
                    "  },",
                    '  "investigations": {',
                    '    "client_lakehouse_extensions": {',
                    '      "ducklake": {',
                    '        "installed": false,',
                    '        "loaded": false',
                    "      },",
                    '      "iceberg": {',
                    '        "installed": false,',
                    '        "loaded": false',
                    "      }",
                    "    },",
                    (
                        '    "ducklake": "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); '
                        'not provisioned",'
                    ),
                    (
                        '    "iceberg": "documented (iceberg_scan, REST catalogues); no R2 '
                        'secret in MotherDuck"'
                    ),
                    "  },",
                    '  "probes": [',
                    "    {",
                    '      "capability": "relational-sql",',
                    '      "detail": "the MotherDuck catalogue lists the configured database",',
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "server-catalogue",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "hybrid-execution",',
                    (
                        '      "detail": "the local policy refused a MotherDuck attach '
                        'before execution",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "local-policy-guard",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "hybrid-execution",',
                    (
                        '      "detail": "SaaS mode refused a local file read '
                        '(PermissionException)",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "remote-saas-isolation",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "json-documents",',
                    (
                        '      "detail": "JSON documents stored in a MotherDuck table and '
                        'queried by path",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "json-column",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "transactions",',
                    (
                        '      "detail": "a rollback left nothing; a two-row commit was '
                        'visible to another session",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "rollback-and-commit",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "columnar-analytics",',
                    (
                        '      "detail": "grouped aggregate over 100,000 rows; remote '
                        'operators: Download Sink, Hash Group By, Seq Scan",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "grouped-aggregate",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "hybrid-execution",',
                    (
                        '      "detail": "a local Arrow table joined a MotherDuck table '
                        '(100 rows; plan: local and remote)",'
                    ),
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "local-remote-join",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "vector-storage",',
                    '      "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",',
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "double-arrays",',
                    '      "status": "verified"',
                    "    },",
                    "    {",
                    '      "capability": "vector-similarity",',
                    '      "detail": "array_cosine_similarity top-5 matches Python to 1e-9",',
                    '      "elapsed_ms": 1.5,',
                    '      "error_kind": null,',
                    '      "probe": "array-cosine",',
                    '      "status": "verified"',
                    "    }",
                    "  ],",
                    '  "provider": "motherduck",',
                    '  "server": {',
                    '    "duckdb": "v0.0.0-example",',
                    '    "motherduck_extension": "v0.0.0-example-extension"',
                    "  }",
                    "}",
                ],
            },
        },
        "capabilities, a remote session reads local files": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', with_database=True, "
                    "read_only=False)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1: connected",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT count(*) FROM md_information_schema.databases "
                    "WHERE name = ?', ['example_db'])"
                ),
                (
                    'remote#1.execute("SELECT count(*) FROM '
                    "read_csv('dpl-saas-mode-probe.csv')\", [])"
                ),
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_documents" (id INTEGER, doc JSON)\', '
                    "[])"
                ),
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_documents" VALUES (1, ?), (2, ?)\', '
                    '[\'{"kind": "gdp", "tags": [1, 2, 3], "nested": {"value": '
                    '7.5}}\', \'{"kind": "cpi", "tags": []}\'])'
                ),
                (
                    "remote#1.execute('SELECT id, json_extract_string(doc, \\'$.kind\\'), "
                    "CAST(json_extract(doc, \\'$.nested.value\\') AS DOUBLE), "
                    "json_array_length(doc, \\'$.tags\\') FROM "
                    '"example_db"."main"."dpl_probe_documents" ORDER BY id\', [])'
                ),
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_events" (id INTEGER, step INTEGER)\', '
                    "[])"
                ),
                "hybrid#2.execute('BEGIN TRANSACTION', [])",
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_events" VALUES (1, 1)\', [])'
                ),
                "hybrid#2.execute('ROLLBACK', [])",
                "hybrid#2.execute('BEGIN TRANSACTION', [])",
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_events" VALUES (2, 1), (3, 2)\', [])'
                ),
                "hybrid#2.execute('COMMIT', [])",
                (
                    "remote#1.execute('SELECT id FROM "
                    '"example_db"."main"."dpl_probe_events" ORDER BY id\', [])'
                ),
                (
                    "remote#1.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_facts" AS SELECT i AS id, i % 7 AS '
                    "grp, CAST(i AS DOUBLE) / 4 AS amount FROM range(100000) t(i)', [])"
                ),
                (
                    "remote#1.execute('SELECT grp, count(*), sum(id) FROM "
                    '"example_db"."main"."dpl_probe_facts" GROUP BY grp ORDER BY grp\', '
                    "[])"
                ),
                (
                    "remote#1.execute('EXPLAIN SELECT grp, count(*), sum(id) FROM "
                    '"example_db"."main"."dpl_probe_facts" GROUP BY grp ORDER BY grp\', '
                    "[])"
                ),
                "hybrid#2.register('__dpl_local_ids', <Arrow table (id int64), 100 rows>)",
                (
                    "hybrid#2.execute('SELECT count(*) FROM __dpl_local_ids l JOIN "
                    '"example_db"."main"."dpl_probe_facts" f USING (id)\', [])'
                ),
                (
                    "hybrid#2.execute('EXPLAIN SELECT count(*) FROM __dpl_local_ids l JOIN "
                    '"example_db"."main"."dpl_probe_facts" f USING (id)\', [])'
                ),
                "hybrid#2.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8)",
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_vectors" (id INTEGER, embedding '
                    "DOUBLE[8])', [])"
                ),
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_vectors" VALUES (?, ?), (?, ?), (?, '
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?)', <7311 "
                    "characters, sha256 "
                    "bb8cfd42ec7bd7577fde5a9eb6fc19bf6278deac25286aaab5beb13f6f9ef17e>)"
                ),
                (
                    "remote#1.execute('SELECT id, embedding FROM "
                    '"example_db"."main"."dpl_probe_vectors"\', [])'
                ),
                (
                    "remote#1.execute('SELECT id, array_cosine_similarity(embedding, CAST(? AS "
                    'DOUBLE[8])) AS score FROM "example_db"."main"."dpl_probe_vectors" '
                    "ORDER BY score DESC, id LIMIT 5', [[-0.693359375, -0.1611328125, "
                    "-0.134765625, 0.8837890625, -0.775390625, -0.73046875, 0.849609375, "
                    "-0.7587890625]])"
                ),
                (
                    'hybrid#2.execute("SELECT extension_name, installed, loaded FROM '
                    "duckdb_extensions() WHERE extension_name IN ('iceberg', 'ducklake') ORDER "
                    'BY extension_name", [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_events"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_facts"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_vectors"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_documents"\', [])'
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "account": {',
                '    "organization_match": "user-name",',
                '    "plan": "free",',
                '    "plan_is_lite": true,',
                '    "region": "example-region-1"',
                "  },",
                '  "capabilities": {',
                '    "columnar-analytics": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "document-store": {',
                '      "documented": "unsupported",',
                '      "probe": "skipped"',
                "    },",
                '    "hybrid-execution": {',
                '      "documented": "verified",',
                '      "probe": "failed"',
                "    },",
                '    "iceberg-tables": {',
                '      "documented": "documented",',
                '      "probe": "skipped"',
                "    },",
                '    "json-documents": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "relational-sql": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "transactions": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "documented",',
                '      "probe": "verified"',
                "    },",
                '    "vector-storage": {',
                '      "documented": "documented",',
                '      "probe": "verified"',
                "    }",
                "  },",
                '  "investigations": {',
                '    "client_lakehouse_extensions": {',
                '      "ducklake": {',
                '        "installed": false,',
                '        "loaded": false',
                "      },",
                '      "iceberg": {',
                '        "installed": false,',
                '        "loaded": false',
                "      }",
                "    },",
                (
                    '    "ducklake": "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not '
                    'provisioned",'
                ),
                (
                    '    "iceberg": "documented (iceberg_scan, REST catalogues); no R2 '
                    'secret in MotherDuck"'
                ),
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "the MotherDuck catalogue lists the configured database",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "server-catalogue",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                (
                    '      "detail": "the local policy refused a MotherDuck attach before '
                    'execution",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "local-policy-guard",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                '      "detail": "refused with IOException",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "remote-saas-isolation",',
                '      "status": "failed"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                (
                    '      "detail": "JSON documents stored in a MotherDuck table and '
                    'queried by path",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "json-column",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "a rollback left nothing; a two-row commit was visible '
                    'to another session",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "rollback-and-commit",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "columnar-analytics",',
                (
                    '      "detail": "grouped aggregate over 100,000 rows; remote '
                    'operators: Download Sink, Hash Group By, Seq Scan",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "grouped-aggregate",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                (
                    '      "detail": "a local Arrow table joined a MotherDuck table (100 '
                    'rows; plan: local and remote)",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "local-remote-join",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-storage",',
                '      "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "double-arrays",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                '      "detail": "array_cosine_similarity top-5 matches Python to 1e-9",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "array-cosine",',
                '      "status": "verified"',
                "    }",
                "  ],",
                '  "provider": "motherduck",',
                '  "server": {',
                '    "duckdb": "v0.0.0-example",',
                '    "motherduck_extension": "v0.0.0-example-extension"',
                "  }",
                "}",
            ],
        },
        "capabilities, a refused similarity query": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', with_database=True, "
                    "read_only=False)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1: connected",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT count(*) FROM md_information_schema.databases "
                    "WHERE name = ?', ['example_db'])"
                ),
                (
                    'remote#1.execute("SELECT count(*) FROM '
                    "read_csv('dpl-saas-mode-probe.csv')\", [])"
                ),
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_documents" (id INTEGER, doc JSON)\', '
                    "[])"
                ),
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_documents" VALUES (1, ?), (2, ?)\', '
                    '[\'{"kind": "gdp", "tags": [1, 2, 3], "nested": {"value": '
                    '7.5}}\', \'{"kind": "cpi", "tags": []}\'])'
                ),
                (
                    "remote#1.execute('SELECT id, json_extract_string(doc, \\'$.kind\\'), "
                    "CAST(json_extract(doc, \\'$.nested.value\\') AS DOUBLE), "
                    "json_array_length(doc, \\'$.tags\\') FROM "
                    '"example_db"."main"."dpl_probe_documents" ORDER BY id\', [])'
                ),
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_events" (id INTEGER, step INTEGER)\', '
                    "[])"
                ),
                "hybrid#2.execute('BEGIN TRANSACTION', [])",
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_events" VALUES (1, 1)\', [])'
                ),
                "hybrid#2.execute('ROLLBACK', [])",
                "hybrid#2.execute('BEGIN TRANSACTION', [])",
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_events" VALUES (2, 1), (3, 2)\', [])'
                ),
                "hybrid#2.execute('COMMIT', [])",
                (
                    "remote#1.execute('SELECT id FROM "
                    '"example_db"."main"."dpl_probe_events" ORDER BY id\', [])'
                ),
                (
                    "remote#1.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_facts" AS SELECT i AS id, i % 7 AS '
                    "grp, CAST(i AS DOUBLE) / 4 AS amount FROM range(100000) t(i)', [])"
                ),
                (
                    "remote#1.execute('SELECT grp, count(*), sum(id) FROM "
                    '"example_db"."main"."dpl_probe_facts" GROUP BY grp ORDER BY grp\', '
                    "[])"
                ),
                (
                    "remote#1.execute('EXPLAIN SELECT grp, count(*), sum(id) FROM "
                    '"example_db"."main"."dpl_probe_facts" GROUP BY grp ORDER BY grp\', '
                    "[])"
                ),
                "hybrid#2.register('__dpl_local_ids', <Arrow table (id int64), 100 rows>)",
                (
                    "hybrid#2.execute('SELECT count(*) FROM __dpl_local_ids l JOIN "
                    '"example_db"."main"."dpl_probe_facts" f USING (id)\', [])'
                ),
                (
                    "hybrid#2.execute('EXPLAIN SELECT count(*) FROM __dpl_local_ids l JOIN "
                    '"example_db"."main"."dpl_probe_facts" f USING (id)\', [])'
                ),
                "hybrid#2.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8)",
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_vectors" (id INTEGER, embedding '
                    "DOUBLE[8])', [])"
                ),
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_vectors" VALUES (?, ?), (?, ?), (?, '
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?)', <7311 "
                    "characters, sha256 "
                    "bb8cfd42ec7bd7577fde5a9eb6fc19bf6278deac25286aaab5beb13f6f9ef17e>)"
                ),
                (
                    "remote#1.execute('SELECT id, embedding FROM "
                    '"example_db"."main"."dpl_probe_vectors"\', [])'
                ),
                (
                    "remote#1.execute('SELECT id, array_cosine_similarity(embedding, CAST(? AS "
                    'DOUBLE[8])) AS score FROM "example_db"."main"."dpl_probe_vectors" '
                    "ORDER BY score DESC, id LIMIT 5', [[-0.693359375, -0.1611328125, "
                    "-0.134765625, 0.8837890625, -0.775390625, -0.73046875, 0.849609375, "
                    "-0.7587890625]])"
                ),
                (
                    'hybrid#2.execute("SELECT extension_name, installed, loaded FROM '
                    "duckdb_extensions() WHERE extension_name IN ('iceberg', 'ducklake') ORDER "
                    'BY extension_name", [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_events"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_facts"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_vectors"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_documents"\', [])'
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "account": {',
                '    "organization_match": "user-name",',
                '    "plan": "free",',
                '    "plan_is_lite": true,',
                '    "region": "example-region-1"',
                "  },",
                '  "capabilities": {',
                '    "columnar-analytics": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "document-store": {',
                '      "documented": "unsupported",',
                '      "probe": "skipped"',
                "    },",
                '    "hybrid-execution": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "iceberg-tables": {',
                '      "documented": "documented",',
                '      "probe": "skipped"',
                "    },",
                '    "json-documents": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "relational-sql": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "transactions": {',
                '      "documented": "verified",',
                '      "probe": "verified"',
                "    },",
                '    "vector-similarity": {',
                '      "documented": "documented",',
                '      "probe": "failed"',
                "    },",
                '    "vector-storage": {',
                '      "documented": "documented",',
                '      "probe": "verified"',
                "    }",
                "  },",
                '  "investigations": {',
                '    "client_lakehouse_extensions": {',
                '      "ducklake": {',
                '        "installed": false,',
                '        "loaded": false',
                "      },",
                '      "iceberg": {',
                '        "installed": false,',
                '        "loaded": false',
                "      }",
                "    },",
                (
                    '    "ducklake": "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not '
                    'provisioned",'
                ),
                (
                    '    "iceberg": "documented (iceberg_scan, REST catalogues); no R2 '
                    'secret in MotherDuck"'
                ),
                "  },",
                '  "probes": [',
                "    {",
                '      "capability": "relational-sql",',
                '      "detail": "the MotherDuck catalogue lists the configured database",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "server-catalogue",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                (
                    '      "detail": "the local policy refused a MotherDuck attach before '
                    'execution",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "local-policy-guard",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                '      "detail": "SaaS mode refused a local file read (PermissionException)",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "remote-saas-isolation",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "json-documents",',
                (
                    '      "detail": "JSON documents stored in a MotherDuck table and '
                    'queried by path",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "json-column",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "transactions",',
                (
                    '      "detail": "a rollback left nothing; a two-row commit was visible '
                    'to another session",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "rollback-and-commit",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "columnar-analytics",',
                (
                    '      "detail": "grouped aggregate over 100,000 rows; remote '
                    'operators: Download Sink, Hash Group By, Seq Scan",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "grouped-aggregate",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "hybrid-execution",',
                (
                    '      "detail": "a local Arrow table joined a MotherDuck table (100 '
                    'rows; plan: local and remote)",'
                ),
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "local-remote-join",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-storage",',
                '      "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": null,',
                '      "probe": "double-arrays",',
                '      "status": "verified"',
                "    },",
                "    {",
                '      "capability": "vector-similarity",',
                '      "detail": "the operation is not permitted under this policy",',
                '      "elapsed_ms": 1.5,',
                '      "error_kind": "PermissionException",',
                '      "probe": "array-cosine",',
                '      "status": "failed"',
                "    }",
                "  ],",
                '  "provider": "motherduck",',
                '  "server": {',
                '    "duckdb": "v0.0.0-example",',
                '    "motherduck_extension": "v0.0.0-example-extension"',
                "  }",
                "}",
            ],
        },
        "capabilities, a trial plan": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', with_database=True, "
                    "read_only=False)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "hybrid#2.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The organisation reports plan \'free_trial\', not Lite; '
                    'hosted writes are refused.", "status": "failed"}'
                ),
            ],
        },
        "capabilities, provider not registered": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', with_database=True, "
                    "read_only=False)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1: connected",
                "remote#1.execute('SELECT version(), md_version()', [])",
                (
                    "remote#1.execute('SELECT count(*) FROM md_information_schema.databases "
                    "WHERE name = ?', ['example_db'])"
                ),
                (
                    'remote#1.execute("SELECT count(*) FROM '
                    "read_csv('dpl-saas-mode-probe.csv')\", [])"
                ),
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_documents" (id INTEGER, doc JSON)\', '
                    "[])"
                ),
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_documents" VALUES (1, ?), (2, ?)\', '
                    '[\'{"kind": "gdp", "tags": [1, 2, 3], "nested": {"value": '
                    '7.5}}\', \'{"kind": "cpi", "tags": []}\'])'
                ),
                (
                    "remote#1.execute('SELECT id, json_extract_string(doc, \\'$.kind\\'), "
                    "CAST(json_extract(doc, \\'$.nested.value\\') AS DOUBLE), "
                    "json_array_length(doc, \\'$.tags\\') FROM "
                    '"example_db"."main"."dpl_probe_documents" ORDER BY id\', [])'
                ),
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_events" (id INTEGER, step INTEGER)\', '
                    "[])"
                ),
                "hybrid#2.execute('BEGIN TRANSACTION', [])",
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_events" VALUES (1, 1)\', [])'
                ),
                "hybrid#2.execute('ROLLBACK', [])",
                "hybrid#2.execute('BEGIN TRANSACTION', [])",
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_events" VALUES (2, 1), (3, 2)\', [])'
                ),
                "hybrid#2.execute('COMMIT', [])",
                (
                    "remote#1.execute('SELECT id FROM "
                    '"example_db"."main"."dpl_probe_events" ORDER BY id\', [])'
                ),
                (
                    "remote#1.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_facts" AS SELECT i AS id, i % 7 AS '
                    "grp, CAST(i AS DOUBLE) / 4 AS amount FROM range(100000) t(i)', [])"
                ),
                (
                    "remote#1.execute('SELECT grp, count(*), sum(id) FROM "
                    '"example_db"."main"."dpl_probe_facts" GROUP BY grp ORDER BY grp\', '
                    "[])"
                ),
                (
                    "remote#1.execute('EXPLAIN SELECT grp, count(*), sum(id) FROM "
                    '"example_db"."main"."dpl_probe_facts" GROUP BY grp ORDER BY grp\', '
                    "[])"
                ),
                "hybrid#2.register('__dpl_local_ids', <Arrow table (id int64), 100 rows>)",
                (
                    "hybrid#2.execute('SELECT count(*) FROM __dpl_local_ids l JOIN "
                    '"example_db"."main"."dpl_probe_facts" f USING (id)\', [])'
                ),
                (
                    "hybrid#2.execute('EXPLAIN SELECT count(*) FROM __dpl_local_ids l JOIN "
                    '"example_db"."main"."dpl_probe_facts" f USING (id)\', [])'
                ),
                "hybrid#2.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8)",
                (
                    "hybrid#2.execute('CREATE OR REPLACE TABLE "
                    '"example_db"."main"."dpl_probe_vectors" (id INTEGER, embedding '
                    "DOUBLE[8])', [])"
                ),
                (
                    "hybrid#2.execute('INSERT INTO "
                    '"example_db"."main"."dpl_probe_vectors" VALUES (?, ?), (?, ?), (?, '
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
                    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?)', <7311 "
                    "characters, sha256 "
                    "bb8cfd42ec7bd7577fde5a9eb6fc19bf6278deac25286aaab5beb13f6f9ef17e>)"
                ),
                (
                    "remote#1.execute('SELECT id, embedding FROM "
                    '"example_db"."main"."dpl_probe_vectors"\', [])'
                ),
                (
                    "remote#1.execute('SELECT id, array_cosine_similarity(embedding, CAST(? AS "
                    'DOUBLE[8])) AS score FROM "example_db"."main"."dpl_probe_vectors" '
                    "ORDER BY score DESC, id LIMIT 5', [[-0.693359375, -0.1611328125, "
                    "-0.134765625, 0.8837890625, -0.775390625, -0.73046875, 0.849609375, "
                    "-0.7587890625]])"
                ),
                (
                    'hybrid#2.execute("SELECT extension_name, installed, loaded FROM '
                    "duckdb_extensions() WHERE extension_name IN ('iceberg', 'ducklake') ORDER "
                    'BY extension_name", [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_events"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_facts"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_vectors"\', [])'
                ),
                (
                    "hybrid#2.execute('DROP TABLE IF EXISTS "
                    '"example_db"."main"."dpl_probe_documents"\', [])'
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'motherduck'; known: .\"",
            "stdout": [],
        },
        "inspect, nothing published": {
            "argv": [
                "inspect",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=True)"
                ),
                "  -> remote#1",
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT table_name, estimated_size, column_count FROM "
                    "duckdb_tables() WHERE database_name = ? AND schema_name = ? ORDER BY "
                    "table_name', ['example_db', 'main'])"
                ),
                (
                    "remote#1.execute('SELECT count(*) FROM information_schema.tables WHERE "
                    "table_catalog = ? AND table_schema = ? AND table_name = ?', "
                    "['example_db', 'main', 'dpl_publications'])"
                ),
                "remote#1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "database": "example_db",',
                '  "publications": [],',
                '  "schema": "main",',
                '  "status": "inspected",',
                '  "tables": []',
                "}",
            ],
        },
        "quota": {
            "argv": [
                "quota",
                "--output",
                "out/quota.json",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=True)"
                ),
                "  -> remote#1",
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                    "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) + "
                    "coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                    "md_information_schema.storage_info', [])"
                ),
                (
                    'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                    "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                    "duckling_size) FROM md_information_schema.compute_usage WHERE start_time "
                    ">= date_trunc('month', now())\", [])"
                ),
                (
                    'remote#1.execute("SELECT count(*), coalesce(sum(epoch(execution_time)), '
                    "0), coalesce(sum(bytes_uploaded), 0), coalesce(sum(bytes_downloaded), 0) "
                    "FROM md_information_schema.query_history WHERE start_time >= "
                    "date_trunc('month', now())\", [])"
                ),
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=True)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "storage_info over 1 owned database(s)",',
                '      "metric": "storage",',
                '      "period": "month-average",',
                '      "provider": "motherduck",',
                '      "ratio": 1e-06,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "bytes",',
                '      "used": 12288.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 10,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "compute_usage uptime x size multiplier, 1 session(s) '
                    'this month",'
                ),
                '      "metric": "compute",',
                '      "period": "month",',
                '      "provider": "motherduck",',
                '      "ratio": 0.02,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "cu-hours",',
                '      "used": 0.2',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 3,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "users",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "users",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 2,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "service-accounts",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "accounts",',
                '      "used": null',
                "    }",
                "  ],",
                '  "observations": {',
                '    "account": {',
                '      "organization_match": "user-name",',
                '      "plan": "free",',
                '      "plan_is_lite": true,',
                '      "region": "example-region-1"',
                "    },",
                '    "duckling_sizes_this_month": [',
                '      "Pulse"',
                "    ],",
                '    "query_activity": {',
                (
                    '      "basis": "query_history: wall-clock time and client transfer, '
                    'not metered compute",'
                ),
                '      "bytes_downloaded": 1536,',
                '      "bytes_uploaded": 2048,',
                '      "execution_seconds": 2.0,',
                '      "queries": 2,',
                '      "status": "observed"',
                "    },",
                '    "token_expiry": {',
                '      "expires_at": null,',
                '      "status": "unknown"',
                "    }",
                "  },",
                '  "provider": "motherduck"',
                "}",
            ],
            "files": {
                "out/quota.json": [
                    "{",
                    '  "assessments": [',
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "lower-bound",',
                    '      "confirms_capacity": false,',
                    '      "limit": 10000000000,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "storage_info over 1 owned database(s)",',
                    '      "metric": "storage",',
                    '      "period": "month-average",',
                    '      "provider": "motherduck",',
                    '      "ratio": 1e-06,',
                    '      "source": "https://example.org/motherduck/pricing",',
                    '      "unit": "bytes",',
                    '      "used": 12288.0',
                    "    },",
                    "    {",
                    '      "action": "ok",',
                    '      "basis": "estimated",',
                    '      "confirms_capacity": false,',
                    '      "limit": 10,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '      "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '      "metric": "compute",',
                    '      "period": "month",',
                    '      "provider": "motherduck",',
                    '      "ratio": 0.02,',
                    '      "source": "https://example.org/motherduck/pricing",',
                    '      "unit": "cu-hours",',
                    '      "used": 0.2',
                    "    },",
                    "    {",
                    '      "action": "unknown",',
                    '      "basis": null,',
                    '      "confirms_capacity": false,',
                    '      "limit": 3,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "not exposed over SQL",',
                    '      "metric": "users",',
                    '      "period": "instant",',
                    '      "provider": "motherduck",',
                    '      "ratio": null,',
                    '      "source": "https://example.org/motherduck/pricing",',
                    '      "unit": "users",',
                    '      "used": null',
                    "    },",
                    "    {",
                    '      "action": "unknown",',
                    '      "basis": null,',
                    '      "confirms_capacity": false,',
                    '      "limit": 2,',
                    '      "measured_at": "2026-12-07T12:00:00+00:00",',
                    '      "method": "not exposed over SQL",',
                    '      "metric": "service-accounts",',
                    '      "period": "instant",',
                    '      "provider": "motherduck",',
                    '      "ratio": null,',
                    '      "source": "https://example.org/motherduck/pricing",',
                    '      "unit": "accounts",',
                    '      "used": null',
                    "    }",
                    "  ],",
                    '  "observations": {',
                    '    "account": {',
                    '      "organization_match": "user-name",',
                    '      "plan": "free",',
                    '      "plan_is_lite": true,',
                    '      "region": "example-region-1"',
                    "    },",
                    '    "duckling_sizes_this_month": [',
                    '      "Pulse"',
                    "    ],",
                    '    "query_activity": {',
                    (
                        '      "basis": "query_history: wall-clock time and client '
                        'transfer, not metered compute",'
                    ),
                    '      "bytes_downloaded": 1536,',
                    '      "bytes_uploaded": 2048,',
                    '      "execution_seconds": 2.0,',
                    '      "queries": 2,',
                    '      "status": "observed"',
                    "    },",
                    '    "token_expiry": {',
                    '      "expires_at": null,',
                    '      "status": "unknown"',
                    "    }",
                    "  },",
                    '  "provider": "motherduck"',
                    "}",
                ],
            },
        },
        "quota, history not on the plan": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=True)"
                ),
                "  -> remote#1",
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                    "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) + "
                    "coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                    "md_information_schema.storage_info', [])"
                ),
                (
                    'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                    "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                    "duckling_size) FROM md_information_schema.compute_usage WHERE start_time "
                    ">= date_trunc('month', now())\", [])"
                ),
                (
                    'remote#1.execute("SELECT count(*), coalesce(sum(epoch(execution_time)), '
                    "0), coalesce(sum(bytes_uploaded), 0), coalesce(sum(bytes_downloaded), 0) "
                    "FROM md_information_schema.query_history WHERE start_time >= "
                    "date_trunc('month', now())\", [])"
                ),
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=True)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "storage_info over 1 owned database(s)",',
                '      "metric": "storage",',
                '      "period": "month-average",',
                '      "provider": "motherduck",',
                '      "ratio": 1e-06,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "bytes",',
                '      "used": 12288.0',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not available on this MotherDuck plan",',
                '      "metric": "compute",',
                '      "period": "month",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "cu-hours",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 3,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "users",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "users",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 2,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "service-accounts",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "accounts",',
                '      "used": null',
                "    }",
                "  ],",
                '  "observations": {',
                '    "account": {',
                '      "organization_match": "user-name",',
                '      "plan": "free",',
                '      "plan_is_lite": true,',
                '      "region": "example-region-1"',
                "    },",
                '    "query_activity": {',
                '      "error": "not available on this MotherDuck plan",',
                '      "error_kind": "Error",',
                '      "status": "unknown"',
                "    },",
                '    "token_expiry": {',
                '      "expires_at": null,',
                '      "status": "unknown"',
                "    }",
                "  },",
                '  "provider": "motherduck"',
                "}",
            ],
        },
        "quota, account and storage unreadable": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=True)"
                ),
                "  -> remote#1",
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                    "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) + "
                    "coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                    "md_information_schema.storage_info', [])"
                ),
                (
                    'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                    "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                    "duckling_size) FROM md_information_schema.compute_usage WHERE start_time "
                    ">= date_trunc('month', now())\", [])"
                ),
                (
                    'remote#1.execute("SELECT count(*), coalesce(sum(epoch(execution_time)), '
                    "0), coalesce(sum(bytes_uploaded), 0), coalesce(sum(bytes_downloaded), 0) "
                    "FROM md_information_schema.query_history WHERE start_time >= "
                    "date_trunc('month', now())\", [])"
                ),
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=True)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "the operation is not permitted under this policy",',
                '      "metric": "storage",',
                '      "period": "month-average",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 10,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "compute_usage uptime x size multiplier, 1 session(s) '
                    'this month",'
                ),
                '      "metric": "compute",',
                '      "period": "month",',
                '      "provider": "motherduck",',
                '      "ratio": 0.02,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "cu-hours",',
                '      "used": 0.2',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 3,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "users",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "users",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 2,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "service-accounts",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "accounts",',
                '      "used": null',
                "    }",
                "  ],",
                '  "observations": {',
                '    "account": {',
                '      "error_kind": "IOException",',
                '      "status": "unknown"',
                "    },",
                '    "duckling_sizes_this_month": [',
                '      "Pulse"',
                "    ],",
                '    "query_activity": {',
                (
                    '      "basis": "query_history: wall-clock time and client transfer, '
                    'not metered compute",'
                ),
                '      "bytes_downloaded": 1536,',
                '      "bytes_uploaded": 2048,',
                '      "execution_seconds": 2.0,',
                '      "queries": 2,',
                '      "status": "observed"',
                "    },",
                '    "token_expiry": {',
                '      "expires_at": null,',
                '      "status": "unknown"',
                "    }",
                "  },",
                '  "provider": "motherduck"',
                "}",
            ],
        },
        "quota, a token expiring in three days": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=True)"
                ),
                "  -> remote#1",
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                    "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) + "
                    "coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                    "md_information_schema.storage_info', [])"
                ),
                (
                    'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                    "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                    "duckling_size) FROM md_information_schema.compute_usage WHERE start_time "
                    ">= date_trunc('month', now())\", [])"
                ),
                (
                    'remote#1.execute("SELECT count(*), coalesce(sum(epoch(execution_time)), '
                    "0), coalesce(sum(bytes_uploaded), 0), coalesce(sum(bytes_downloaded), 0) "
                    "FROM md_information_schema.query_history WHERE start_time >= "
                    "date_trunc('month', now())\", [])"
                ),
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=True)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "assessments": [',
                "    {",
                '      "action": "ok",',
                '      "basis": "lower-bound",',
                '      "confirms_capacity": false,',
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "storage_info over 1 owned database(s)",',
                '      "metric": "storage",',
                '      "period": "month-average",',
                '      "provider": "motherduck",',
                '      "ratio": 1e-06,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "bytes",',
                '      "used": 12288.0',
                "    },",
                "    {",
                '      "action": "ok",',
                '      "basis": "estimated",',
                '      "confirms_capacity": false,',
                '      "limit": 10,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                (
                    '      "method": "compute_usage uptime x size multiplier, 1 session(s) '
                    'this month",'
                ),
                '      "metric": "compute",',
                '      "period": "month",',
                '      "provider": "motherduck",',
                '      "ratio": 0.02,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "cu-hours",',
                '      "used": 0.2',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 3,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "users",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "users",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 2,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "service-accounts",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "accounts",',
                '      "used": null',
                "    }",
                "  ],",
                '  "observations": {',
                '    "account": {',
                '      "organization_match": "user-name",',
                '      "plan": "free",',
                '      "plan_is_lite": true,',
                '      "region": "example-region-1"',
                "    },",
                '    "duckling_sizes_this_month": [',
                '      "Pulse"',
                "    ],",
                '    "query_activity": {',
                (
                    '      "basis": "query_history: wall-clock time and client transfer, '
                    'not metered compute",'
                ),
                '      "bytes_downloaded": 1536,',
                '      "bytes_uploaded": 2048,',
                '      "execution_seconds": 2.0,',
                '      "queries": 2,',
                '      "status": "observed"',
                "    },",
                '    "token_expiry": {',
                '      "expires_at": "2026-12-10T12:00:00+00:00",',
                '      "status": "expires"',
                "    }",
                "  },",
                '  "provider": "motherduck"',
                "}",
            ],
        },
        "quota, provider not registered": {
            "argv": [
                "quota",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=True)"
                ),
                "  -> remote#1",
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                    "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) + "
                    "coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                    "md_information_schema.storage_info', [])"
                ),
                (
                    'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                    "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                    "duckling_size) FROM md_information_schema.compute_usage WHERE start_time "
                    ">= date_trunc('month', now())\", [])"
                ),
                (
                    'remote#1.execute("SELECT count(*), coalesce(sum(epoch(execution_time)), '
                    "0), coalesce(sum(bytes_uploaded), 0), coalesce(sum(bytes_downloaded), 0) "
                    "FROM md_information_schema.query_history WHERE start_time >= "
                    "date_trunc('month', now())\", [])"
                ),
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', "
                    "with_database=False, read_only=True)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": "raised KeyError: \"Unknown provider 'motherduck' in measurements.\"",
            "stdout": [],
        },
        "publish, preview without a token": [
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
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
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
                    '    "columns": [',
                    '      "geo VARCHAR",',
                    '      "sector VARCHAR",',
                    '      "year SMALLINT",',
                    '      "value DOUBLE",',
                    '      "flagged BOOLEAN",',
                    '      "observed DATE",',
                    '      "loaded_at TIMESTAMP"',
                    "    ],",
                    (
                        '    "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '    "database": "example_db",',
                    '    "dataset_id": "example-dataset.observations",',
                    '    "key": [',
                    '      "geo",',
                    '      "sector",',
                    '      "year"',
                    "    ],",
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "rows": 5,',
                    '    "schema": "main",',
                    '    "table": "observations__0123456789ab"',
                    "  },",
                    '  "status": "preview"',
                    "}",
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
                    '    "columns": [',
                    '      "geo VARCHAR",',
                    '      "sector VARCHAR",',
                    '      "year SMALLINT",',
                    '      "value DOUBLE",',
                    '      "flagged BOOLEAN",',
                    '      "observed DATE",',
                    '      "loaded_at TIMESTAMP"',
                    "    ],",
                    (
                        '    "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '    "database": "example_db",',
                    '    "dataset_id": "example-dataset.observations",',
                    '    "key": [',
                    '      "geo",',
                    '      "sector",',
                    '      "year"',
                    "    ],",
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "rows": 5,',
                    '    "schema": "main",',
                    '    "table": "observations__0123456789ab"',
                    "  },",
                    '  "status": "preview"',
                    "}",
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
                    "--backend",
                    "r2",
                    "--receipt",
                    "x.json",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='r2', cache_root=~/.cache/data-platform-lab/research, "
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
                    '    "columns": [',
                    '      "geo VARCHAR",',
                    '      "sector VARCHAR",',
                    '      "year SMALLINT",',
                    '      "value DOUBLE",',
                    '      "flagged BOOLEAN",',
                    '      "observed DATE",',
                    '      "loaded_at TIMESTAMP"',
                    "    ],",
                    (
                        '    "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '    "database": "example_db",',
                    '    "dataset_id": "example-dataset.observations",',
                    '    "key": [',
                    '      "geo",',
                    '      "sector",',
                    '      "year"',
                    "    ],",
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "rows": 5,',
                    '    "schema": "main",',
                    '    "table": "observations__0123456789ab"',
                    "  },",
                    '  "status": "preview"',
                    "}",
                ],
            },
        ],
        "publish, preview with a reserved database": {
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
            "exit": 2,
            "stdout": [
                (
                    '{"error": "The MotherDuck target is incomplete or invalid.", '
                    '"invalid": ["MOTHERDUCK_DATABASE"], "missing": [], "status": '
                    '"failed"}'
                ),
            ],
        },
        "publish --apply without a token": {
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
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MotherDuck settings are incomplete, invalid or unsafe.", '
                    '"invalid": [], "missing": ["MOTHERDUCK_TOKEN"], "status": '
                    '"failed"}'
                ),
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
        "publish, a column without a mapping": {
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
                (
                    '{"error": "No MotherDuck mapping for column value (DECIMAL(9,2)).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publish --apply, again, reconcile, inspect, compare": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#2.execute('SELECT current_database()', [])",
                    (
                        "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#2.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                        'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                        'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                        'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                    ),
                    "hybrid#2.unregister('__dpl_source')",
                    (
                        "remote#1.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#1.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#2.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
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
                        '  "columns": [',
                        '    "geo VARCHAR",',
                        '    "sector VARCHAR",',
                        '    "year SMALLINT",',
                        '    "value DOUBLE",',
                        '    "flagged BOOLEAN",',
                        '    "observed DATE",',
                        '    "loaded_at TIMESTAMP"',
                        "  ],",
                        (
                            '  "content_sha256": '
                            '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4'
                            '",'
                        ),
                        '  "database": "example_db",',
                        '  "dataset_id": "example-dataset.observations",',
                        '  "finished_at": "2026-12-07T12:00:00+00:00",',
                        '  "gates": {',
                        '    "column-profile": "passed",',
                        '    "content-sha256": "passed",',
                        '    "key-uniqueness": "passed",',
                        '    "ledger": "passed",',
                        '    "row-count": "passed",',
                        '    "schema": "passed"',
                        "  },",
                        '  "key": [',
                        '    "geo",',
                        '    "sector",',
                        '    "year"',
                        "  ],",
                        (
                            '  "parquet_sha256": '
                            '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'
                            '",'
                        ),
                        '  "provider": "motherduck",',
                        '  "quota_gate": {',
                        '    "action": "ok",',
                        '    "assessments": [',
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "lower-bound",',
                        '        "confirms_capacity": false,',
                        '        "limit": 10000000000,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "storage_info over 1 owned database(s)",',
                        '        "metric": "storage",',
                        '        "period": "month-average",',
                        '        "provider": "motherduck",',
                        '        "ratio": 1e-06,',
                        '        "source": "https://example.org/motherduck/pricing",',
                        '        "unit": "bytes",',
                        '        "used": 12288.0',
                        "      },",
                        "      {",
                        '        "action": "ok",',
                        '        "basis": "estimated",',
                        '        "confirms_capacity": false,',
                        '        "limit": 10,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        (
                            '        "method": "compute_usage uptime x size multiplier, 1 '
                            'session(s) this month",'
                        ),
                        '        "metric": "compute",',
                        '        "period": "month",',
                        '        "provider": "motherduck",',
                        '        "ratio": 0.02,',
                        '        "source": "https://example.org/motherduck/pricing",',
                        '        "unit": "cu-hours",',
                        '        "used": 0.2',
                        "      },",
                        "      {",
                        '        "action": "unknown",',
                        '        "basis": null,',
                        '        "confirms_capacity": false,',
                        '        "limit": 3,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "not exposed over SQL",',
                        '        "metric": "users",',
                        '        "period": "instant",',
                        '        "provider": "motherduck",',
                        '        "ratio": null,',
                        '        "source": "https://example.org/motherduck/pricing",',
                        '        "unit": "users",',
                        '        "used": null',
                        "      },",
                        "      {",
                        '        "action": "unknown",',
                        '        "basis": null,',
                        '        "confirms_capacity": false,',
                        '        "limit": 2,',
                        '        "measured_at": "2026-12-07T12:00:00+00:00",',
                        '        "method": "not exposed over SQL",',
                        '        "metric": "service-accounts",',
                        '        "period": "instant",',
                        '        "provider": "motherduck",',
                        '        "ratio": null,',
                        '        "source": "https://example.org/motherduck/pricing",',
                        '        "unit": "accounts",',
                        '        "used": null',
                        "      }",
                        "    ],",
                        '    "essential": false,',
                        '    "large": false,',
                        '    "observations": {',
                        '      "duckling_sizes_this_month": [',
                        '        "Pulse"',
                        "      ]",
                        "    }",
                        "  },",
                        '  "rows": 5,',
                        '  "schema": "main",',
                        '  "started_at": "2026-12-07T12:00:00+00:00",',
                        '  "status": "published",',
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
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#3",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#4",
                    "hybrid#4: connected",
                    (
                        "hybrid#4.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#3.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#4.execute('SELECT current_database()', [])",
                    (
                        "hybrid#4.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "remote#3.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#3.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#3.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#3.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#3.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    "remote#3.close()",
                    "hybrid#4.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "reused",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "reconcile",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--output",
                    "out/reconcile.json",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#5",
                    "remote#5: connected",
                    (
                        "remote#5.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#5.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "remote#5.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#5.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#5.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#5.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#5.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    "remote#5.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "accepted_at": "2026-12-07 12:00:00",',
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "dataset_id": "example-dataset.observations",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "rows": 5,',
                    '  "status": "reconciled",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
                "files": {
                    "out/reconcile.json": [
                        "{",
                        '  "accepted_at": "2026-12-07 12:00:00",',
                        (
                            '  "content_sha256": '
                            '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4'
                            '",'
                        ),
                        '  "dataset_id": "example-dataset.observations",',
                        '  "gates": {',
                        '    "column-profile": "passed",',
                        '    "content-sha256": "passed",',
                        '    "key-uniqueness": "passed",',
                        '    "row-count": "passed",',
                        '    "schema": "passed"',
                        "  },",
                        '  "rows": 5,',
                        '  "status": "reconciled",',
                        '  "table": "observations__0123456789ab"',
                        "}",
                    ],
                },
            },
            {
                "argv": [
                    "inspect",
                    "--output",
                    "out/inspect.json",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#6",
                    "remote#6: connected",
                    (
                        "remote#6.execute('SELECT table_name, estimated_size, column_count "
                        "FROM duckdb_tables() WHERE database_name = ? AND schema_name = ? "
                        "ORDER BY table_name', ['example_db', 'main'])"
                    ),
                    (
                        "remote#6.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#6.execute('SELECT dataset_id, parquet_sha256, content_sha256, "
                        "table_name, row_count, CAST(accepted_at AS VARCHAR) AS accepted_at "
                        'FROM "example_db"."main"."dpl_publications" ORDER BY '
                        "accepted_at DESC', [])"
                    ),
                    "remote#6.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "database": "example_db",',
                    '  "publications": [',
                    "    {",
                    '      "accepted_at": "2026-12-07 12:00:00",',
                    (
                        '      "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '      "dataset_id": "example-dataset.observations",',
                    (
                        '      "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '      "row_count": 5,',
                    '      "table_name": "observations__0123456789ab"',
                    "    }",
                    "  ],",
                    '  "schema": "main",',
                    '  "status": "inspected",',
                    '  "tables": [',
                    "    {",
                    '      "column_count": 7,',
                    '      "estimated_size": 1,',
                    '      "table_name": "dpl_publications"',
                    "    },",
                    "    {",
                    '      "column_count": 7,',
                    '      "estimated_size": 5,',
                    '      "table_name": "observations__0123456789ab"',
                    "    }",
                    "  ]",
                    "}",
                ],
                "files": {
                    "out/inspect.json": [
                        "{",
                        '  "database": "example_db",',
                        '  "publications": [',
                        "    {",
                        '      "accepted_at": "2026-12-07 12:00:00",',
                        (
                            '      "content_sha256": '
                            '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4'
                            '",'
                        ),
                        '      "dataset_id": "example-dataset.observations",',
                        (
                            '      "parquet_sha256": '
                            '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'
                            '",'
                        ),
                        '      "row_count": 5,',
                        '      "table_name": "observations__0123456789ab"',
                        "    }",
                        "  ],",
                        '  "schema": "main",',
                        '  "status": "inspected",',
                        '  "tables": [',
                        "    {",
                        '      "column_count": 7,',
                        '      "estimated_size": 1,',
                        '      "table_name": "dpl_publications"',
                        "    },",
                        "    {",
                        '      "column_count": 7,',
                        '      "estimated_size": 5,',
                        '      "table_name": "observations__0123456789ab"',
                        "    }",
                        "  ]",
                        "}",
                    ],
                },
            },
            {
                "argv": [
                    "compare",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--output",
                    "out/compare.json",
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#7",
                    "remote#7: connected",
                    (
                        "remote#7.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#7.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'local', with_database=True, read_only=True)"
                    ),
                    "  -> local#8",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=True)"
                    ),
                    "  -> hybrid#9",
                    "local#8: connected",
                    (
                        "local#8.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        'local#8.execute(\'SELECT "geo", count(*), count("value"), '
                        'min("value"), max("value") FROM "__dpl_source" GROUP BY 1 ORDER '
                        "BY 1', [])"
                    ),
                    (
                        'remote#7.execute(\'SELECT "geo", count(*), count("value"), '
                        'min("value"), max("value") FROM '
                        '"example_db"."main"."observations__0123456789ab" GROUP BY 1 '
                        "ORDER BY 1', [])"
                    ),
                    "hybrid#9: connected",
                    (
                        "hybrid#9.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        'hybrid#9.execute(\'SELECT count(*) FROM "__dpl_source" s JOIN '
                        '"example_db"."main"."observations__0123456789ab" r USING '
                        '("geo", "sector", "year")\', [])'
                    ),
                    (
                        'remote#7.execute(\'EXPLAIN SELECT "geo", count(*), count("value"), '
                        'min("value"), max("value") FROM '
                        '"example_db"."main"."observations__0123456789ab" GROUP BY 1 '
                        "ORDER BY 1', [])"
                    ),
                    (
                        'hybrid#9.execute(\'EXPLAIN SELECT count(*) FROM "__dpl_source" s '
                        'JOIN "example_db"."main"."observations__0123456789ab" r USING '
                        '("geo", "sector", "year")\', [])'
                    ),
                    "remote#7.close()",
                    "local#8.close()",
                    "hybrid#9.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "aggregate": "count(*), count, min and max of value GROUP BY geo",',
                    '  "groups": 2,',
                    '  "policies": {',
                    '    "hybrid": {',
                    '      "elapsed_ms": 1.5,',
                    '      "execution": {',
                    '        "basis": "plan-markers",',
                    '        "local_operators": [',
                    '          "Download Source",',
                    '          "Hash Join"',
                    "        ],",
                    '        "remote_operators": [',
                    '          "Download Sink",',
                    '          "Hash Group By",',
                    '          "Seq Scan"',
                    "        ],",
                    '        "runs": "local and remote"',
                    "      },",
                    '      "matched_rows": 5,',
                    ('      "relation": "local Arrow joined with the MotherDuck table on the key"'),
                    "    },",
                    '    "local": {',
                    '      "elapsed_ms": 1.5,',
                    '      "execution": {',
                    '        "basis": "policy",',
                    '        "local_operators": [],',
                    '        "remote_operators": [],',
                    '        "runs": "local"',
                    "      },",
                    '      "relation": "pinned Parquet (Arrow)"',
                    "    },",
                    '    "remote": {',
                    '      "elapsed_ms": 1.5,',
                    '      "execution": {',
                    '        "basis": "plan-markers",',
                    '        "local_operators": [',
                    '          "Download Source",',
                    '          "Hash Join"',
                    "        ],",
                    '        "remote_operators": [',
                    '          "Download Sink",',
                    '          "Hash Group By",',
                    '          "Seq Scan"',
                    "        ],",
                    '        "runs": "local and remote"',
                    "      },",
                    '      "relation": "accepted MotherDuck table"',
                    "    }",
                    "  },",
                    '  "results_match": true,',
                    '  "status": "compared",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
                "files": {
                    "out/compare.json": [
                        "{",
                        '  "aggregate": "count(*), count, min and max of value GROUP BY geo",',
                        '  "groups": 2,',
                        '  "policies": {',
                        '    "hybrid": {',
                        '      "elapsed_ms": 1.5,',
                        '      "execution": {',
                        '        "basis": "plan-markers",',
                        '        "local_operators": [',
                        '          "Download Source",',
                        '          "Hash Join"',
                        "        ],",
                        '        "remote_operators": [',
                        '          "Download Sink",',
                        '          "Hash Group By",',
                        '          "Seq Scan"',
                        "        ],",
                        '        "runs": "local and remote"',
                        "      },",
                        '      "matched_rows": 5,',
                        (
                            '      "relation": "local Arrow joined with the MotherDuck '
                            'table on the key"'
                        ),
                        "    },",
                        '    "local": {',
                        '      "elapsed_ms": 1.5,',
                        '      "execution": {',
                        '        "basis": "policy",',
                        '        "local_operators": [],',
                        '        "remote_operators": [],',
                        '        "runs": "local"',
                        "      },",
                        '      "relation": "pinned Parquet (Arrow)"',
                        "    },",
                        '    "remote": {',
                        '      "elapsed_ms": 1.5,',
                        '      "execution": {',
                        '        "basis": "plan-markers",',
                        '        "local_operators": [',
                        '          "Download Source",',
                        '          "Hash Join"',
                        "        ],",
                        '        "remote_operators": [',
                        '          "Download Sink",',
                        '          "Hash Group By",',
                        '          "Seq Scan"',
                        "        ],",
                        '        "runs": "local and remote"',
                        "      },",
                        '      "relation": "accepted MotherDuck table"',
                        "    }",
                        "  },",
                        '  "results_match": true,',
                        '  "status": "compared",',
                        '  "table": "observations__0123456789ab"',
                        "}",
                    ],
                },
            },
        ],
        "publish --apply, interrupted, then recovered": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#2.execute('SELECT current_database()', [])",
                    (
                        "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#2.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                        'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                        'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                        'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                    ),
                    "hybrid#2.unregister('__dpl_source')",
                    (
                        "remote#1.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#1.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#2.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "reconcile",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#3",
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#3.close()",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#4",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#5",
                    "hybrid#5: connected",
                    (
                        "hybrid#5.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#4: connected",
                    (
                        "remote#4.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#4.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#5.execute('SELECT current_database()', [])",
                    (
                        "hybrid#5.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#4.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#4.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#5.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#4.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#4.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#4.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#4.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#4.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#5.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#4.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#4.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#4.close()",
                    "hybrid#5.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "recovered",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
        ],
        "publish --apply, the quota gate, then essential": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#3",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#4",
                    "hybrid#4: connected",
                    (
                        "hybrid#4.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#3.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#4.execute('SELECT current_database()', [])",
                    (
                        "hybrid#4.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#4.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#4.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#4.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                        'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                        'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                        'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                    ),
                    "hybrid#4.unregister('__dpl_source')",
                    (
                        "remote#3.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#3.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#3.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#3.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#3.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#4.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#3.close()",
                    "hybrid#4.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "stop-non-essential",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1.04153,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 10415295692.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": true,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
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
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', with_database=True, "
                    "read_only=False)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                    "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) + "
                    "coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                    "md_information_schema.storage_info', [])"
                ),
                (
                    'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                    "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                    "duckling_size) FROM md_information_schema.compute_usage WHERE start_time "
                    ">= date_trunc('month', now())\", [])"
                ),
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "Quota gate refused the publication (restrict-large).", '
                    '"status": "failed"}'
                ),
            ],
        },
        "publish --apply, a business plan": {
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
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', with_database=True, "
                    "read_only=False)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "hybrid#2.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The organisation reports plan \'business\', not Lite; hosted '
                    'writes are refused.", "status": "failed"}'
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
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=False)"
                ),
                "  -> remote#1",
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'hybrid', with_database=True, "
                    "read_only=False)"
                ),
                "  -> hybrid#2",
                "hybrid#2: connected",
                (
                    "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                    "md_user_info()', [])"
                ),
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                    "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) + "
                    "coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                    "md_information_schema.storage_info', [])"
                ),
                (
                    'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                    "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                    "duckling_size) FROM md_information_schema.compute_usage WHERE start_time "
                    ">= date_trunc('month', now())\", [])"
                ),
                "hybrid#2.execute('SELECT current_database()', [])",
                (
                    "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                    '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                    "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT NULL, "
                    "content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, row_count "
                    "BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY KEY (dataset_id, "
                    "parquet_sha256))', [])"
                ),
                (
                    "remote#1.execute('SELECT count(*) FROM information_schema.tables WHERE "
                    "table_catalog = ? AND table_schema = ? AND table_name = ?', "
                    "['example_db', 'main', 'dpl_publications'])"
                ),
                (
                    "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                    "CAST(accepted_at AS VARCHAR) FROM "
                    '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                    "parquet_sha256 = ?', ['example-dataset.observations', "
                    "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                ),
                (
                    "hybrid#2.execute('SELECT count(*) FROM information_schema.tables WHERE "
                    "table_catalog = ? AND table_schema = ? AND table_name = ?', "
                    "['example_db', 'main', 'observations__0123456789ab'])"
                ),
                (
                    "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                    "string, year int16, value double, flagged bool, observed date32[day], "
                    "loaded_at timestamp[us]), 5 rows>)"
                ),
                (
                    "hybrid#2.execute('CREATE TABLE "
                    '"example_db"."main"."observations__0123456789ab" AS SELECT '
                    'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                    '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                    'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                    'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                    'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                ),
                "hybrid#2.unregister('__dpl_source')",
                "remote#1.close()",
                "hybrid#2.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "execute failed under the hybrid policy: the operation is '
                    'not permitted under this policy (PermissionException).", "kind": '
                    '"PermissionException", "policy": "hybrid", "status": "failed"}'
                ),
            ],
        },
        "reconcile, changed content": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#2.execute('SELECT current_database()', [])",
                    (
                        "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#2.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                        'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                        'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                        'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                    ),
                    "hybrid#2.unregister('__dpl_source')",
                    (
                        "remote#1.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#1.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#2.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "reconcile",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#3",
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "remote#3.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#3.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#3.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#3.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    "remote#3.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "The profile of column value differs from the source.", '
                        '"status": "failed"}'
                    ),
                ],
            },
        ],
        "reconcile and publish, the ledger differs": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#2.execute('SELECT current_database()', [])",
                    (
                        "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#2.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                        'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                        'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                        'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                    ),
                    "hybrid#2.unregister('__dpl_source')",
                    (
                        "remote#1.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#1.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#2.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "reconcile",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#3",
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#3.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "The ledger records different content for these pins.", '
                        '"status": "failed"}'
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
                ],
                "calls": [
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#4",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#5",
                    "hybrid#5: connected",
                    (
                        "hybrid#5.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#4: connected",
                    (
                        "remote#4.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#4.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#5.execute('SELECT current_database()', [])",
                    (
                        "hybrid#5.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#4.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#4.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#4.close()",
                    "hybrid#5.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "The ledger records different content for this Parquet '
                        'pin.", "status": "failed"}'
                    ),
                ],
            },
        ],
        "reconcile and compare, nothing accepted": [
            {
                "argv": [
                    "reconcile",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#1",
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    "remote#1.close()",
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
                    "compare",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#2",
                    "remote#2: connected",
                    (
                        "remote#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    "remote#2.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "Publish and accept the table before comparing '
                        'policies.", "status": "failed"}'
                    ),
                ],
            },
        ],
        "compare, the aggregates differ": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#2.execute('SELECT current_database()', [])",
                    (
                        "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#2.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                        'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                        'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                        'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                    ),
                    "hybrid#2.unregister('__dpl_source')",
                    (
                        "remote#1.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#1.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#2.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "compare",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#3",
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'local', with_database=True, read_only=True)"
                    ),
                    "  -> local#4",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=True)"
                    ),
                    "  -> hybrid#5",
                    "local#4: connected",
                    (
                        "local#4.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        'local#4.execute(\'SELECT "geo", count(*), count("value"), '
                        'min("value"), max("value") FROM "__dpl_source" GROUP BY 1 ORDER '
                        "BY 1', [])"
                    ),
                    (
                        'remote#3.execute(\'SELECT "geo", count(*), count("value"), '
                        'min("value"), max("value") FROM '
                        '"example_db"."main"."observations__0123456789ab" GROUP BY 1 '
                        "ORDER BY 1', [])"
                    ),
                    "remote#3.close()",
                    "local#4.close()",
                ],
                "exit": 4,
                "stdout": [
                    '{"error": "Local and remote aggregates differ.", "status": "failed"}',
                ],
            },
        ],
        "compare, the join loses a row": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#2.execute('SELECT current_database()', [])",
                    (
                        "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#2.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                        'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                        'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                        'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                    ),
                    "hybrid#2.unregister('__dpl_source')",
                    (
                        "remote#1.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#1.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#2.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "compare",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#3",
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'local', with_database=True, read_only=True)"
                    ),
                    "  -> local#4",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=True)"
                    ),
                    "  -> hybrid#5",
                    "local#4: connected",
                    (
                        "local#4.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        'local#4.execute(\'SELECT "geo", count(*), count("value"), '
                        'min("value"), max("value") FROM "__dpl_source" GROUP BY 1 ORDER '
                        "BY 1', [])"
                    ),
                    (
                        'remote#3.execute(\'SELECT "geo", count(*), count("value"), '
                        'min("value"), max("value") FROM '
                        '"example_db"."main"."observations__0123456789ab" GROUP BY 1 '
                        "ORDER BY 1', [])"
                    ),
                    "hybrid#5: connected",
                    (
                        "hybrid#5.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        'hybrid#5.execute(\'SELECT count(*) FROM "__dpl_source" s JOIN '
                        '"example_db"."main"."observations__0123456789ab" r USING '
                        '("geo", "sector", "year")\', [])'
                    ),
                    "remote#3.close()",
                    "local#4.close()",
                    "hybrid#5.close()",
                ],
                "exit": 4,
                "stdout": [
                    (
                        '{"error": "The hybrid join did not match every source row.", '
                        '"status": "failed"}'
                    ),
                ],
            },
        ],
        "compare, nothing numeric": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#2.execute('SELECT current_database()', [])",
                    (
                        "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year string), 2 rows>)"
                    ),
                    (
                        "hybrid#2.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS VARCHAR) AS "year" FROM '
                        '"__dpl_source"\', [])'
                    ),
                    "hybrid#2.unregister('__dpl_source')",
                    (
                        "remote#1.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#1.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#2.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'b55e7189df138b5dfbcfddd571d55e09761165ab13eebcebefe89778768c45bd', "
                        "'observations__0123456789ab', 2, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year VARCHAR"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"b55e7189df138b5dfbcfddd571d55e09761165ab13eebcebefe89778768c45bd",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 2,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "compare",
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#3",
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'local', with_database=True, read_only=True)"
                    ),
                    "  -> local#4",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=True)"
                    ),
                    "  -> hybrid#5",
                    "local#4: connected",
                    (
                        "local#4.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year string), 2 rows>)"
                    ),
                    "remote#3.close()",
                    "local#4.close()",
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
        "query, local": {
            "argv": [
                "query",
                "--sql",
                "SELECT i FROM range(10) t(i) WHERE i >= ?",
                "--params",
                "[7]",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                "local#1.sql('SELECT i FROM range(10) t(i) WHERE i >= ?', [7])",
                "local#1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "policy": "local",',
                '  "rows": [',
                "    [",
                "      7",
                "    ],",
                "    [",
                "      8",
                "    ],",
                "    [",
                "      9",
                "    ]",
                "  ],",
                '  "rows_returned": 3,',
                '  "status": "queried",',
                '  "truncated": false',
                "}",
            ],
        },
        "query, local, bounded and explained, to a file": {
            "argv": [
                "query",
                "--sql",
                "SELECT i, i * 0.5 AS half, 'x' || i AS label FROM range(5) t(i) ORDER BY i",
                "--max-rows",
                "2",
                "--explain",
                "--output",
                "out/query.json",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                (
                    "local#1.sql(\"SELECT i, i * 0.5 AS half, 'x' || i AS label FROM range(5) "
                    't(i) ORDER BY i", None)'
                ),
                "local#1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "execution": {',
                '    "basis": "policy",',
                '    "local_operators": [],',
                '    "remote_operators": [],',
                '    "runs": "local"',
                "  },",
                '  "policy": "local",',
                '  "rows": [',
                "    [",
                "      0,",
                '      "0.0",',
                '      "x0"',
                "    ],",
                "    [",
                "      1,",
                '      "0.5",',
                '      "x1"',
                "    ]",
                "  ],",
                '  "rows_returned": 2,',
                '  "status": "queried",',
                '  "truncated": true',
                "}",
            ],
            "files": {
                "out/query.json": [
                    "{",
                    '  "execution": {',
                    '    "basis": "policy",',
                    '    "local_operators": [],',
                    '    "remote_operators": [],',
                    '    "runs": "local"',
                    "  },",
                    '  "policy": "local",',
                    '  "rows": [',
                    "    [",
                    "      0,",
                    '      "0.0",',
                    '      "x0"',
                    "    ],",
                    "    [",
                    "      1,",
                    '      "0.5",',
                    '      "x1"',
                    "    ]",
                    "  ],",
                    '  "rows_returned": 2,',
                    '  "status": "queried",',
                    '  "truncated": true',
                    "}",
                ],
            },
        },
        "query, local, every parameter type": {
            "argv": [
                "query",
                "--sql",
                "SELECT ?, ?, ?, ?, ?",
                "--params",
                '["text", 1, 2.5, true, null]',
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                "local#1.sql('SELECT ?, ?, ?, ?, ?', ['text', 1, 2.5, True, None])",
                "local#1.close()",
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "policy": "local",',
                '  "rows": [',
                "    [",
                '      "text",',
                "      1,",
                "      2.5,",
                "      true,",
                "      null",
                "    ]",
                "  ],",
                '  "rows_returned": 1,',
                '  "status": "queried",',
                '  "truncated": false',
                "}",
            ],
        },
        "query, local, with pins": [
            {
                "argv": [
                    "query",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--sql",
                    "SELECT geo, count(*) FROM source GROUP BY 1 ORDER BY 1",
                ],
                "calls": [
                    "engines(None, 'local', with_database=True, read_only=True)",
                    "  -> local#1",
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=~/.cache/data-platform-lab/research, "
                        "environ=['DPL_ENV_DIR'], root=<root>)"
                    ),
                    "local#1: connected",
                    (
                        "local#1.register('source', <Arrow table (geo string, sector string, "
                        "year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    "local#1.sql('SELECT geo, count(*) FROM source GROUP BY 1 ORDER BY 1', None)",
                    "local#1.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "policy": "local",',
                    '  "rows": [',
                    "    [",
                    '      "AAA",',
                    "      3",
                    "    ],",
                    "    [",
                    '      "BBB",',
                    "      2",
                    "    ]",
                    "  ],",
                    '  "rows_returned": 2,',
                    '  "source": {',
                    '    "dataset_id": "example-dataset.observations",',
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "rows": 5,',
                    '    "view": "source"',
                    "  },",
                    '  "status": "queried",',
                    '  "truncated": false',
                    "}",
                ],
            },
            {
                "argv": [
                    "query",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--sql",
                    "SELECT count(*) FROM source",
                ],
                "calls": [
                    "engines(None, 'local', with_database=True, read_only=True)",
                    "  -> local#2",
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    "local#2: connected",
                    (
                        "local#2.register('source', <Arrow table (geo string, sector string, "
                        "year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    "local#2.sql('SELECT count(*) FROM source', None)",
                    "local#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "policy": "local",',
                    '  "rows": [',
                    "    [",
                    "      5",
                    "    ]",
                    "  ],",
                    '  "rows_returned": 1,',
                    '  "source": {',
                    '    "dataset_id": "example-dataset.observations",',
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "rows": 5,',
                    '    "view": "source"',
                    "  },",
                    '  "status": "queried",',
                    '  "truncated": false',
                    "}",
                ],
            },
        ],
        "query, local, a MotherDuck reference": {
            "argv": [
                "query",
                "--sql",
                "SELECT * FROM 'md:example_db'",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "query failed under the local policy: the local policy '
                    'refuses MotherDuck references.", "kind": null, "policy": "local", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query, local, a write": {
            "argv": [
                "query",
                "--sql",
                "CREATE TABLE t AS SELECT 1",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                "local#1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "stream failed under the local policy: only one SELECT '
                    'statement is accepted.", "kind": null, "policy": "local", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query, local, two statements": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1; SELECT 2",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                "local#1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "stream failed under the local policy: only one SELECT '
                    'statement is accepted.", "kind": null, "policy": "local", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query, local, params not JSON": {
            "argv": [
                "query",
                "--sql",
                "SELECT ?",
                "--params",
                "[1,",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                '{"error": "--params must be a JSON array.", "status": "failed"}',
            ],
        },
        "query, local, params an object": {
            "argv": [
                "query",
                "--sql",
                "SELECT ?",
                "--params",
                '{"a": 1}',
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "--params must be a JSON array of strings, numbers, booleans '
                    'or null.", "status": "failed"}'
                ),
            ],
        },
        "query, local, params nested": {
            "argv": [
                "query",
                "--sql",
                "SELECT ?",
                "--params",
                "[[1]]",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "--params must be a JSON array of strings, numbers, booleans '
                    'or null.", "status": "failed"}'
                ),
            ],
        },
        "query, local, --max-rows 0": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--max-rows",
                "0",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                '{"error": "--max-rows must be between 1 and 10000.", "status": "failed"}',
            ],
        },
        "query, local, --max-rows too many": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
                "--max-rows",
                "10001",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                '{"error": "--max-rows must be between 1 and 10000.", "status": "failed"}',
            ],
        },
        "query, local, some pins": {
            "argv": [
                "query",
                "--dataset",
                "example-dataset.observations",
                "--sql",
                "SELECT 1",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "--dataset, --catalog and --parquet are given together.", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query, local, --accepted under the local policy": {
            "argv": [
                "query",
                "--accepted",
                "example-dataset.observations",
                "--sql",
                "SELECT 1",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "--accepted reads MotherDuck; choose the remote or hybrid '
                    'policy.", "status": "failed"}'
                ),
            ],
        },
        "query, local, a missing table": {
            "argv": [
                "query",
                "--sql",
                "SELECT * FROM missing_table",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                "local#1.sql('SELECT * FROM missing_table', None)",
                "local#1.close()",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "stream failed under the local policy: a catalog object is '
                    'missing or already exists (CatalogException).", "kind": '
                    '"CatalogException", "policy": "local", "status": "failed"}'
                ),
            ],
        },
        "query, remote, token missing": {
            "argv": [
                "query",
                "--policy",
                "remote",
                "--sql",
                "SELECT 1",
            ],
            "calls": [],
            "exit": 2,
            "stdout": [
                (
                    '{"error": "MotherDuck settings are incomplete, invalid or unsafe.", '
                    '"invalid": [], "missing": ["MOTHERDUCK_TOKEN"], "status": '
                    '"failed"}'
                ),
            ],
        },
        "query, remote, pins": {
            "argv": [
                "query",
                "--policy",
                "remote",
                "--dataset",
                "example-dataset.observations",
                "--catalog",
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                "--parquet",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "--sql",
                "SELECT 1",
            ],
            "calls": [],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The remote policy cannot read local data; choose local or '
                    'hybrid.", "status": "failed"}'
                ),
            ],
        },
        "query, remote, no table accepted": {
            "argv": [
                "query",
                "--policy",
                "remote",
                "--accepted",
                "example-dataset.observations",
                "--sql",
                "SELECT * FROM {accepted}",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=True)"
                ),
                "  -> remote#1",
                "remote#1: connected",
                (
                    "remote#1.execute('SELECT count(*) FROM information_schema.tables WHERE "
                    "table_catalog = ? AND table_schema = ? AND table_name = ?', "
                    "['example_db', 'main', 'dpl_publications'])"
                ),
                "remote#1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "No accepted MotherDuck table exists for that dataset.", '
                    '"status": "failed"}'
                ),
            ],
        },
        "query, remote, --accepted without the marker": {
            "argv": [
                "query",
                "--policy",
                "remote",
                "--accepted",
                "example-dataset.observations",
                "--sql",
                "SELECT 1",
            ],
            "calls": [
                (
                    "engines(('example_db', 'main', {'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'}), 'remote', with_database=True, "
                    "read_only=True)"
                ),
                "  -> remote#1",
            ],
            "exit": 4,
            "stdout": [
                '{"error": "--accepted needs {accepted} in the SQL.", "status": "failed"}',
            ],
        },
        "query, remote and hybrid, accepted": [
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
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=False)"
                    ),
                    "  -> remote#1",
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=False)"
                    ),
                    "  -> hybrid#2",
                    "hybrid#2: connected",
                    (
                        "hybrid#2.execute('SELECT org_name, username, org_type, region FROM "
                        "md_user_info()', [])"
                    ),
                    "remote#1: connected",
                    (
                        "remote#1.execute('SELECT coalesce(sum(coalesce(active_bytes, 0) + "
                        "coalesce(historical_bytes, 0) + coalesce(retained_for_clone_bytes, 0) "
                        "+ coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
                        "md_information_schema.storage_info', [])"
                    ),
                    (
                        'remote#1.execute("SELECT coalesce(sum(uptime_seconds * '
                        "duckling_size_multiplier), 0) / 3600.0, count(*), list(DISTINCT "
                        "duckling_size) FROM md_information_schema.compute_usage WHERE "
                        "start_time >= date_trunc('month', now())\", [])"
                    ),
                    "hybrid#2.execute('SELECT current_database()', [])",
                    (
                        "hybrid#2.execute('CREATE TABLE IF NOT EXISTS "
                        '"example_db"."main"."dpl_publications" (dataset_id VARCHAR NOT '
                        "NULL, parquet_sha256 VARCHAR NOT NULL, catalog_sha256 VARCHAR NOT "
                        "NULL, content_sha256 VARCHAR NOT NULL, table_name VARCHAR NOT NULL, "
                        "row_count BIGINT NOT NULL, accepted_at TIMESTAMP NOT NULL, PRIMARY "
                        "KEY (dataset_id, parquet_sha256))', [])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    (
                        "hybrid#2.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "hybrid#2.register('__dpl_source', <Arrow table (geo string, sector "
                        "string, year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#2.execute('CREATE TABLE "
                        '"example_db"."main"."observations__0123456789ab" AS SELECT '
                        'CAST("geo" AS VARCHAR) AS "geo", CAST("sector" AS VARCHAR) AS '
                        '"sector", CAST("year" AS SMALLINT) AS "year", CAST("value" AS '
                        'DOUBLE) AS "value", CAST("flagged" AS BOOLEAN) AS "flagged", '
                        'CAST("observed" AS DATE) AS "observed", CAST("loaded_at" AS '
                        'TIMESTAMP) AS "loaded_at" FROM "__dpl_source"\', [])'
                    ),
                    "hybrid#2.unregister('__dpl_source')",
                    (
                        "remote#1.execute('SELECT column_name, upper(data_type) FROM "
                        "information_schema.columns WHERE table_catalog = ? AND table_schema = "
                        "? AND table_name = ? ORDER BY ordinal_position', ['example_db', "
                        "'main', 'observations__0123456789ab'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count(*) FROM (SELECT DISTINCT "geo", '
                        '"sector", "year" FROM '
                        '"example_db"."main"."observations__0123456789ab")\', [])'
                    ),
                    (
                        'remote#1.execute(\'SELECT count("geo"), min("geo"), max("geo"), '
                        'count("sector"), min("sector"), max("sector"), count("year"), '
                        'min("year"), max("year"), count("value"), min("value"), '
                        'max("value"), count("flagged"), min("flagged"), '
                        'max("flagged"), count("observed"), min("observed"), '
                        'max("observed"), count("loaded_at"), min("loaded_at"), '
                        'max("loaded_at") FROM '
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "remote#1.execute('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab"\', [])'
                    ),
                    (
                        "hybrid#2.execute('INSERT INTO "
                        '"example_db"."main"."dpl_publications" VALUES (?, ?, ?, ?, ?, '
                        "?, CAST(? AS TIMESTAMP))', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4', "
                        "'observations__0123456789ab', 5, '2026-12-07T12:00:00'])"
                    ),
                    (
                        "remote#1.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#1.execute('SELECT content_sha256, table_name, row_count, "
                        "CAST(accepted_at AS VARCHAR) FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? AND '
                        "parquet_sha256 = ?', ['example-dataset.observations', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'])"
                    ),
                    "remote#1.close()",
                    "hybrid#2.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    (
                        '  "catalog_sha256": '
                        '"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",'
                    ),
                    '  "columns": [',
                    '    "geo VARCHAR",',
                    '    "sector VARCHAR",',
                    '    "year SMALLINT",',
                    '    "value DOUBLE",',
                    '    "flagged BOOLEAN",',
                    '    "observed DATE",',
                    '    "loaded_at TIMESTAMP"',
                    "  ],",
                    (
                        '  "content_sha256": '
                        '"ded841d96f3a0708bae20cd17b3f2d15ce29e25006bd5c639b549b4ab1b3f6a4",'
                    ),
                    '  "database": "example_db",',
                    '  "dataset_id": "example-dataset.observations",',
                    '  "finished_at": "2026-12-07T12:00:00+00:00",',
                    '  "gates": {',
                    '    "column-profile": "passed",',
                    '    "content-sha256": "passed",',
                    '    "key-uniqueness": "passed",',
                    '    "ledger": "passed",',
                    '    "row-count": "passed",',
                    '    "schema": "passed"',
                    "  },",
                    '  "key": [',
                    '    "geo",',
                    '    "sector",',
                    '    "year"',
                    "  ],",
                    (
                        '  "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '  "provider": "motherduck",',
                    '  "quota_gate": {',
                    '    "action": "ok",',
                    '    "assessments": [',
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "lower-bound",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10000000000,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "storage_info over 1 owned database(s)",',
                    '        "metric": "storage",',
                    '        "period": "month-average",',
                    '        "provider": "motherduck",',
                    '        "ratio": 1e-06,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "bytes",',
                    '        "used": 12288.0',
                    "      },",
                    "      {",
                    '        "action": "ok",',
                    '        "basis": "estimated",',
                    '        "confirms_capacity": false,',
                    '        "limit": 10,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    (
                        '        "method": "compute_usage uptime x size multiplier, 1 '
                        'session(s) this month",'
                    ),
                    '        "metric": "compute",',
                    '        "period": "month",',
                    '        "provider": "motherduck",',
                    '        "ratio": 0.02,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "cu-hours",',
                    '        "used": 0.2',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 3,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "users",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "users",',
                    '        "used": null',
                    "      },",
                    "      {",
                    '        "action": "unknown",',
                    '        "basis": null,',
                    '        "confirms_capacity": false,',
                    '        "limit": 2,',
                    '        "measured_at": "2026-12-07T12:00:00+00:00",',
                    '        "method": "not exposed over SQL",',
                    '        "metric": "service-accounts",',
                    '        "period": "instant",',
                    '        "provider": "motherduck",',
                    '        "ratio": null,',
                    '        "source": "https://example.org/motherduck/pricing",',
                    '        "unit": "accounts",',
                    '        "used": null',
                    "      }",
                    "    ],",
                    '    "essential": false,',
                    '    "large": false,',
                    '    "observations": {',
                    '      "duckling_sizes_this_month": [',
                    '        "Pulse"',
                    "      ]",
                    "    }",
                    "  },",
                    '  "rows": 5,',
                    '  "schema": "main",',
                    '  "started_at": "2026-12-07T12:00:00+00:00",',
                    '  "status": "published",',
                    '  "table": "observations__0123456789ab"',
                    "}",
                ],
            },
            {
                "argv": [
                    "query",
                    "--policy",
                    "remote",
                    "--accepted",
                    "example-dataset.observations",
                    "--sql",
                    "SELECT geo, sector, year FROM {accepted} ORDER BY 1, 2, 3",
                    "--max-rows",
                    "2",
                    "--explain",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#3",
                    "remote#3: connected",
                    (
                        "remote#3.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#3.execute('SELECT table_name, parquet_sha256 FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? '
                        "ORDER BY accepted_at DESC LIMIT 1', ['example-dataset.observations'])"
                    ),
                    (
                        "remote#3.sql('SELECT geo, sector, year FROM "
                        '"example_db"."main"."observations__0123456789ab" ORDER BY 1, 2, '
                        "3', None)"
                    ),
                    (
                        "remote#3.execute('EXPLAIN SELECT geo, sector, year FROM "
                        '"example_db"."main"."observations__0123456789ab" ORDER BY 1, 2, '
                        "3', [])"
                    ),
                    "remote#3.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "accepted": {',
                    '    "dataset_id": "example-dataset.observations",',
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "table": "observations__0123456789ab"',
                    "  },",
                    '  "execution": {',
                    '    "basis": "plan-markers",',
                    '    "local_operators": [',
                    '      "Download Source",',
                    '      "Hash Join"',
                    "    ],",
                    '    "remote_operators": [',
                    '      "Download Sink",',
                    '      "Hash Group By",',
                    '      "Seq Scan"',
                    "    ],",
                    '    "runs": "local and remote"',
                    "  },",
                    '  "policy": "remote",',
                    '  "rows": [',
                    "    [",
                    '      "AAA",',
                    '      "A",',
                    "      2020",
                    "    ],",
                    "    [",
                    '      "AAA",',
                    '      "A",',
                    "      2021",
                    "    ]",
                    "  ],",
                    '  "rows_returned": 2,',
                    '  "status": "queried",',
                    '  "truncated": true',
                    "}",
                ],
            },
            {
                "argv": [
                    "query",
                    "--policy",
                    "hybrid",
                    "--dataset",
                    "example-dataset.observations",
                    "--catalog",
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "--parquet",
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                    "--cache-root",
                    "cache",
                    "--accepted",
                    "example-dataset.observations",
                    "--sql",
                    "SELECT count(*) FROM source s JOIN {accepted} r USING (geo, sector, year)",
                    "--explain",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'hybrid', with_database=True, read_only=True)"
                    ),
                    "  -> hybrid#4",
                    "hybrid#4: connected",
                    (
                        "hybrid#4.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "hybrid#4.execute('SELECT table_name, parquet_sha256 FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? '
                        "ORDER BY accepted_at DESC LIMIT 1', ['example-dataset.observations'])"
                    ),
                    (
                        "resolver('example-dataset.observations', "
                        "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                        "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                        "backend='cache', cache_root=cache, environ=['DPL_ENV_DIR'], "
                        "root=<root>)"
                    ),
                    (
                        "hybrid#4.register('source', <Arrow table (geo string, sector string, "
                        "year int16, value double, flagged bool, observed date32[day], "
                        "loaded_at timestamp[us]), 5 rows>)"
                    ),
                    (
                        "hybrid#4.sql('SELECT count(*) FROM source s JOIN "
                        '"example_db"."main"."observations__0123456789ab" r USING (geo, '
                        "sector, year)', None)"
                    ),
                    (
                        "hybrid#4.execute('EXPLAIN SELECT count(*) FROM source s JOIN "
                        '"example_db"."main"."observations__0123456789ab" r USING (geo, '
                        "sector, year)', [])"
                    ),
                    "hybrid#4.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "accepted": {',
                    '    "dataset_id": "example-dataset.observations",',
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "table": "observations__0123456789ab"',
                    "  },",
                    '  "execution": {',
                    '    "basis": "plan-markers",',
                    '    "local_operators": [',
                    '      "Download Source",',
                    '      "Hash Join"',
                    "    ],",
                    '    "remote_operators": [',
                    '      "Download Sink",',
                    '      "Hash Group By",',
                    '      "Seq Scan"',
                    "    ],",
                    '    "runs": "local and remote"',
                    "  },",
                    '  "policy": "hybrid",',
                    '  "rows": [',
                    "    [",
                    "      5",
                    "    ]",
                    "  ],",
                    '  "rows_returned": 1,',
                    '  "source": {',
                    '    "dataset_id": "example-dataset.observations",',
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "rows": 5,',
                    '    "view": "source"',
                    "  },",
                    '  "status": "queried",',
                    '  "truncated": false',
                    "}",
                ],
            },
            {
                "argv": [
                    "query",
                    "--policy",
                    "remote",
                    "--accepted",
                    "example-dataset.observations",
                    "--sql",
                    "SELECT * FROM {accepted} WHERE year = ? ORDER BY 1, 2",
                    "--params",
                    "[2020]",
                    "--parquet-out",
                    "exports/observations.parquet",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#5",
                    "remote#5: connected",
                    (
                        "remote#5.execute('SELECT count(*) FROM information_schema.tables "
                        "WHERE table_catalog = ? AND table_schema = ? AND table_name = ?', "
                        "['example_db', 'main', 'dpl_publications'])"
                    ),
                    (
                        "remote#5.execute('SELECT table_name, parquet_sha256 FROM "
                        '"example_db"."main"."dpl_publications" WHERE dataset_id = ? '
                        "ORDER BY accepted_at DESC LIMIT 1', ['example-dataset.observations'])"
                    ),
                    (
                        "remote#5.sql('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab" WHERE year = ? '
                        "ORDER BY 1, 2', [2020])"
                    ),
                    (
                        "exporter('remote', 'SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab" WHERE year = ? '
                        "ORDER BY 1, 2', [2020], 'exports/observations.parquet')"
                    ),
                    (
                        "remote#5.sql('SELECT * FROM "
                        '"example_db"."main"."observations__0123456789ab" WHERE year = ? '
                        "ORDER BY 1, 2', [2020])"
                    ),
                    "remote#5.close()",
                ],
                "exit": 0,
                "stdout": [
                    "{",
                    '  "accepted": {',
                    '    "dataset_id": "example-dataset.observations",',
                    (
                        '    "parquet_sha256": '
                        '"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",'
                    ),
                    '    "table": "observations__0123456789ab"',
                    "  },",
                    '  "parquet": {',
                    '    "columns": [',
                    '      "geo",',
                    '      "sector",',
                    '      "year",',
                    '      "value",',
                    '      "flagged",',
                    '      "observed",',
                    '      "loaded_at"',
                    "    ],",
                    '    "path": "exports/observations.parquet",',
                    '    "rows": 3',
                    "  },",
                    '  "policy": "remote",',
                    '  "rows": [',
                    "    [",
                    '      "AAA",',
                    '      "A",',
                    "      2020,",
                    "      1.5,",
                    "      true,",
                    '      "2020-12-31",',
                    '      "2026-01-02 03:04:05"',
                    "    ],",
                    "    [",
                    '      "AAA",',
                    '      "B",',
                    "      2020,",
                    "      -0.25,",
                    "      null,",
                    "      null,",
                    '      "2026-01-02 03:04:06"',
                    "    ],",
                    "    [",
                    '      "BBB",',
                    '      "A",',
                    "      2020,",
                    "      1e-09,",
                    "      true,",
                    '      "2020-06-30",',
                    "      null",
                    "    ]",
                    "  ],",
                    '  "rows_returned": 3,',
                    '  "status": "queried",',
                    '  "truncated": false',
                    "}",
                ],
            },
            {
                "argv": [
                    "query",
                    "--policy",
                    "remote",
                    "--sql",
                    'DELETE FROM example_db.main."observations__0123456789ab"',
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#6",
                    "remote#6: connected",
                    "remote#6.close()",
                ],
                "exit": 3,
                "stdout": [
                    (
                        '{"error": "stream failed under the remote policy: only one SELECT '
                        'statement is accepted.", "kind": null, "policy": "remote", '
                        '"status": "failed"}'
                    ),
                ],
            },
            {
                "argv": [
                    "query",
                    "--policy",
                    "remote",
                    "--sql",
                    "SELECT count(*) FROM read_csv('x.csv')",
                ],
                "calls": [
                    (
                        "engines(('example_db', 'main', {'motherduck_token': "
                        "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'}), "
                        "'remote', with_database=True, read_only=True)"
                    ),
                    "  -> remote#7",
                    "remote#7: connected",
                    "remote#7.sql(\"SELECT count(*) FROM read_csv('x.csv')\", None)",
                    "remote#7.close()",
                ],
                "exit": 3,
                "stdout": [
                    (
                        '{"error": "stream failed under the remote policy: the operation is '
                        'not permitted under this policy (PermissionException).", "kind": '
                        '"PermissionException", "policy": "remote", "status": '
                        '"failed"}'
                    ),
                ],
            },
        ],
        "query --parquet-out, refused by the exporter": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1 AS one",
                "--parquet-out",
                "one.parquet",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                "local#1.sql('SELECT 1 AS one', None)",
                "exporter('local', 'SELECT 1 AS one', [], 'one.parquet')",
                "local#1.close()",
            ],
            "exit": 4,
            "stdout": [
                (
                    '{"error": "The Parquet target already exists; it is never '
                    'overwritten.", "status": "failed"}'
                ),
            ],
        },
        "query --parquet-out, no exporter installed": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1 AS one",
                "--parquet-out",
                "one.parquet",
            ],
            "calls": [
                "engines(None, 'local', with_database=True, read_only=True)",
                "  -> local#1",
                "local#1: connected",
                "local#1.sql('SELECT 1 AS one', None)",
                "local#1.close()",
            ],
            "exit": (
                "raised RuntimeError: No Parquet exporter is installed; the data-platform-lab "
                "entry point installs one."
            ),
            "stdout": [],
        },
        "default engines: query, local": {
            "argv": [
                "query",
                "--sql",
                "SELECT 6 * 7 AS answer",
            ],
            "calls": [
                "import_module('duckdb')",
                (
                    "duckdb.connect(':memory:', config={'autoload_known_extensions': False, "
                    "'autoinstall_known_extensions': False, 'allow_community_extensions': "
                    "False})"
                ),
            ],
            "exit": 0,
            "stdout": [
                "{",
                '  "policy": "local",',
                '  "rows": [',
                "    [",
                "      42",
                "    ]",
                "  ],",
                '  "rows_returned": 1,',
                '  "status": "queried",',
                '  "truncated": false',
                "}",
            ],
        },
        "default engines: query, DuckDB missing": {
            "argv": [
                "query",
                "--sql",
                "SELECT 1",
            ],
            "calls": [
                "import_module('duckdb')",
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "connect failed under the local policy: DuckDB is not '
                    'installed (poetry install --extras motherduck, or analytics).", '
                    '"kind": null, "policy": "local", "status": "failed"}'
                ),
            ],
        },
        "default engines: connect": {
            "argv": [
                "connect",
            ],
            "calls": [
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:?saas_mode=true', config={'motherduck_token': "
                    "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'})"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "connect failed under the remote policy: network or I/O '
                    'failure (IOException).", "kind": "IOException", "policy": '
                    '"remote", "status": "failed"}'
                ),
            ],
        },
        "default engines: capabilities": {
            "argv": [
                "capabilities",
            ],
            "calls": [
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:example_db', config={'motherduck_token': "
                    "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'})"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "connect failed under the hybrid policy: network or I/O '
                    'failure (IOException).", "kind": "IOException", "policy": '
                    '"hybrid", "status": "failed"}'
                ),
            ],
        },
        "default engines: inspect": {
            "argv": [
                "inspect",
            ],
            "calls": [
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:example_db?saas_mode=true', "
                    "config={'motherduck_token': '<MOTHERDUCK_TOKEN>', 'custom_user_agent': "
                    "'data-platform-lab'})"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "connect failed under the remote policy: network or I/O '
                    'failure (IOException).", "kind": "IOException", "policy": '
                    '"remote", "status": "failed"}'
                ),
            ],
        },
        "default engines: quota": {
            "argv": [
                "quota",
            ],
            "calls": [
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:example_db?saas_mode=true', "
                    "config={'motherduck_token': '<MOTHERDUCK_TOKEN>', 'custom_user_agent': "
                    "'data-platform-lab'})"
                ),
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:example_db?saas_mode=true', "
                    "config={'motherduck_token': '<MOTHERDUCK_TOKEN>', 'custom_user_agent': "
                    "'data-platform-lab'})"
                ),
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:example_db?saas_mode=true', "
                    "config={'motherduck_token': '<MOTHERDUCK_TOKEN>', 'custom_user_agent': "
                    "'data-platform-lab'})"
                ),
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:', config={'motherduck_token': '<MOTHERDUCK_TOKEN>', "
                    "'custom_user_agent': 'data-platform-lab'})"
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
                '      "limit": 10000000000,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "network or I/O failure",',
                '      "metric": "storage",',
                '      "period": "month-average",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "bytes",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 10,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "network or I/O failure",',
                '      "metric": "compute",',
                '      "period": "month",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "cu-hours",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 3,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "users",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "users",',
                '      "used": null',
                "    },",
                "    {",
                '      "action": "unknown",',
                '      "basis": null,',
                '      "confirms_capacity": false,',
                '      "limit": 2,',
                '      "measured_at": "2026-12-07T12:00:00+00:00",',
                '      "method": "not exposed over SQL",',
                '      "metric": "service-accounts",',
                '      "period": "instant",',
                '      "provider": "motherduck",',
                '      "ratio": null,',
                '      "source": "https://example.org/motherduck/pricing",',
                '      "unit": "accounts",',
                '      "used": null',
                "    }",
                "  ],",
                '  "observations": {',
                '    "account": {',
                '      "error_kind": "IOException",',
                '      "status": "unknown"',
                "    },",
                '    "query_activity": {',
                '      "error": "network or I/O failure",',
                '      "error_kind": "IOException",',
                '      "status": "unknown"',
                "    },",
                '    "token_expiry": {',
                '      "expires_at": null,',
                '      "status": "unknown"',
                "    }",
                "  },",
                '  "provider": "motherduck"',
                "}",
            ],
        },
        "default engines: query --policy remote --sql SELECT 1": {
            "argv": [
                "query",
                "--policy",
                "remote",
                "--sql",
                "SELECT 1",
            ],
            "calls": [
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:example_db?saas_mode=true', "
                    "config={'motherduck_token': '<MOTHERDUCK_TOKEN>', 'custom_user_agent': "
                    "'data-platform-lab'})"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "connect failed under the remote policy: network or I/O '
                    'failure (IOException).", "kind": "IOException", "policy": '
                    '"remote", "status": "failed"}'
                ),
            ],
        },
        "default engines: query --policy hybrid --sql SELECT 1": {
            "argv": [
                "query",
                "--policy",
                "hybrid",
                "--sql",
                "SELECT 1",
            ],
            "calls": [
                "import_module('duckdb')",
                (
                    "duckdb.connect('md:example_db', config={'motherduck_token': "
                    "'<MOTHERDUCK_TOKEN>', 'custom_user_agent': 'data-platform-lab'})"
                ),
            ],
            "exit": 3,
            "stdout": [
                (
                    '{"error": "connect failed under the hybrid policy: network or I/O '
                    'failure (IOException).", "kind": "IOException", "policy": '
                    '"hybrid", "status": "failed"}'
                ),
            ],
        },
        "default_engines": [
            "local: returned ('local', True, True)",
            "local with settings: returned ('local', False, True)",
            "remote without settings: raised ValueError: A MotherDuck engine needs settings.",
            "hybrid without settings: raised ValueError: A MotherDuck engine needs settings.",
            "remote: returned ('remote', True, True)",
            "hybrid: returned ('hybrid', False, True)",
        ],
        "constants": {
            "__all__": [
                "EXIT_CONFIGURATION",
                "EXIT_DATABASE",
                "EXIT_REJECTED",
                "main",
            ],
            "TOKEN_WARNING": "14 days, 0:00:00",
            "MAX_ROWS": 10000,
            "ACCEPTED": "{accepted}",
            "QUERY_SOURCE": "source",
            "exit codes": [
                2,
                3,
                4,
            ],
            "export without an exporter": (
                "raised RuntimeError: No Parquet exporter is installed; the data-platform-lab "
                "entry point installs one."
            ),
        },
    },
}


CLI_MODULES = SimpleNamespace(
    cli=connectors_motherduck_cli,
    support=connectors_cli_support,
    engine=analytical_engine,
    capabilities=connectors_capabilities,
    publication=motherduck_publication,
    quota=connectors_quota,
    vector=connectors_vector,
    model=core_providers,
    tables=core_tables,
    errors=core_errors,
)
"""This package's modules, in the roles the scenarios give the lab's."""
CLI_CASES = [(scenario, case) for scenario, cases in CLI_FROZEN.items() for case in cases]
LAB_CACHE = Path.home() / ".cache/data-platform-lab/research"
"""The lab's research cache: what the lab's root sets ``DEFAULT_CACHE`` to."""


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
    """No token appears, neither the fake one nor a JWT-shaped one: only the placeholder.

    Every JWT-shaped token of the scenarios starts with the same encoded header.
    """
    text = repr(CLI_FROZEN)
    assert TOKEN not in text
    assert _token(None).partition(".")[0] not in text
    assert text.count("<MOTHERDUCK_TOKEN>") > 5


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
