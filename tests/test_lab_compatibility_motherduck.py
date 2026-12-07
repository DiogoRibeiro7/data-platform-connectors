"""Byte-equality with data-platform-lab for the MotherDuck capability probes and quota figures.

Every statement the capability probes send, with its parameters (the ``dpl_probe_*`` tables and
their cleanup, the JSON documents, the synthetic vectors and the similarity query, the local file
read that SaaS mode must refuse), the probe results, the capability reports, and the quota
queries, measurements and observations must not change when the lab starts importing these
modules from here: the lab's MotherDuck database has run these probes, and its reports and quota
figures are compared with earlier ones. The scenarios below drive
``analytical.motherduck.capabilities`` and ``analytical.motherduck.quota`` through the real
``AnalyticalEngine``, whose remote and hybrid connections are recording stand-ins answering from
one scripted MotherDuck database; DuckDB, pyarrow, the clocks and the vector helpers are recording
stand-ins too. Each case is a log, in order, of every call made on the stand-ins (arguments shown
by ``repr``; a long one by its length, SHA-256 and first characters) and of what each step
returned or raised, or the report it described.

The same code was run against the lab's ``motherduck/capabilities.py`` and ``motherduck/quota.py``
(with its ``analytical/engine.py``, ``config/motherduck.py``, ``config/providers.py`` and
``vector.py``) at ``SOURCE_COMMIT``, a ``git archive`` export of ``python/src``, on Python 3.11,
3.12, 3.13 and 3.14, which agreed; its results are frozen in ``LAB_FROZEN``.

The lab seeds its synthetic probe vectors with ``LAB_SEED``. Here the seed is the module global
``capabilities.VECTOR_SEED``, ``"dpl-probe"`` by default and read on every run; the lab's cases
run with it set to ``LAB_SEED``, as the lab is to set it, and give the lab's bytes.
``DEFAULT_SEED_FROZEN`` holds the vector scenario with the default seed: it was computed by this
package when the seed became a setting, not by the lab. Every other identifier is a neutral
example, and the token is fake.
"""

from __future__ import annotations

import hashlib
import math
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, get_args

import pytest
from data_platform_core.config import providers as core_providers
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors.analytical import engine as analytical_engine
from data_platform_connectors.analytical.motherduck import capabilities as connectors_capabilities
from data_platform_connectors.analytical.motherduck import quota as connectors_quota
from data_platform_connectors.analytical.motherduck import settings as motherduck_settings
from data_platform_connectors.providers import documented
from data_platform_connectors.providers import registry as provider_registry

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
LAB_SEED = "dpl-motherduck"
"""The seed the lab's ``Probes.vectors`` hard-codes at ``SOURCE_COMMIT``; here ``VECTOR_SEED``."""


# Shared scenario code.
#
# Everything from here to the frozen values is the code that was run against the lab's
# motherduck/capabilities.py and motherduck/quota.py (with its analytical/engine.py,
# config/motherduck.py, config/providers.py and vector.py) at SOURCE_COMMIT. Each scenario takes
# ``modules``, the modules it drives in the roles the lab's play (``engine``, ``capabilities``,
# ``quota``, ``settings`` for ``MotherDuckSettings`` and ``Secret``, and ``model``, the provider
# model), and ``register``, which makes a mapping of providers the registry that ``provider``
# reads. The remote and hybrid sessions are the real ``AnalyticalEngine``; their connections are
# recording stand-ins that answer from one scripted MotherDuck database. DuckDB, pyarrow, the
# clocks and the vector helpers are replaced by recording stand-ins too, so every call is logged
# in order. Every input is a neutral example, and the token is fake.

LONG = 1000
"""An argument whose ``repr`` is longer is logged as its length, SHA-256 and first characters."""
TOKEN = "dpltestAAAA.dpltestBBBB.dpltestCCCC"  # shaped like a token; not a credential
DATABASE = "example_db"
SCHEMA = "main"
VERSIONS = ("v2.0.1", "v2.0.1-example")
"""What ``version()`` and ``md_version()`` answer."""
NOW = datetime(2026, 12, 7, 12, 0, 0, 654321, tzinfo=UTC)
REMOTE_PLAN = "\n".join(("╭─ Hash Group By (R) ───────╮", "╭─ Seq Scan (R) ────────────╮"))
HYBRID_PLAN = "\n".join(
    (
        "╭─ Download Source (L) ─────╮",
        "╭─ Hash Join (L) ───────────╮",
        "╭─ Download Sink (R) ───────╮",
        "╭─ Seq Scan (R) ────────────╮",
    )
)
LOCAL_PLAN = "┌───────────────────────────┐\n│       HASH_GROUP_BY       │"
"""A plan without MotherDuck's ``(L)``/``(R)`` markers."""
Answer = tuple[tuple[str, ...], list[tuple[Any, ...]]]
Responder = Callable[[str, str, list[Any]], Answer]


def _shown(value: Any) -> str:
    """``repr``, an object without one of its own by its type, a long one shortened."""
    text = repr(value)
    if text == object.__repr__(value):
        text = f"<{type(value).__name__}>"
    if len(text) <= LONG:
        return text
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return f"<{len(text)} characters, sha256 {digest}, from {text[:60]!r}>"


def _raised(error: BaseException) -> str:
    return f"raised {type(error).__name__}: {error}"


def _plain(value: Any) -> Any:
    """An outcome as plain data: tuples as lists, mapping keys as strings."""
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(item) for item in value]
    return value


def _described(function: Callable[[], Any]) -> Any:
    """What ``function()`` returned, or the error it raised as one line."""
    try:
        return function()
    except Exception as error:
        return _raised(error)


class _Recorder:
    """The ordered log of every call made on the stand-ins, and of each step's outcome."""

    def __init__(self) -> None:
        self.log: list[str] = []

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        shown = [_shown(item) for item in args]
        shown += [f"{key}={_shown(item)}" for key, item in kwargs.items()]
        self.log.append(f"{name}({', '.join(shown)})")

    def step(self, function: Callable[[], Any], show: Callable[[Any], str] = _shown) -> Any:
        """Run ``function`` and log what it returned (as ``show`` shows it) or raised; ``None``
        if it raised."""
        try:
            result = function()
        except Exception as error:
            self.log.append(_raised(error))
            return None
        self.log.append(f"returned {show(result)}")
        return result


class _Shown:
    """A stand-in value whose ``repr`` is ``text``."""

    def __init__(self, text: str, num_rows: int = 0) -> None:
        self.text = text
        self.num_rows = num_rows

    def __repr__(self) -> str:
        return self.text


def _error(kind: str, message: str) -> Exception:
    """An exception named like a DuckDB exception class; the engine keeps the class name only."""
    error_type: type[Exception] = type(kind, (Exception,), {})
    return error_type(message)


class _Cursor:
    def __init__(self, answer: Answer) -> None:
        columns, self.rows = answer
        self.description = [(name,) for name in columns] or None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self.rows)


class _Connection:
    """A recording stand-in for a DuckDB connection; ``respond`` answers every statement.

    Statement types are read from each ``;``-separated part's first word.
    """

    def __init__(self, recorder: _Recorder, name: str, respond: Responder) -> None:
        self.recorder = recorder
        self.name = name
        self.respond = respond

    def execute(self, sql: str, *args: Any) -> _Cursor:
        self.recorder.record(f"{self.name}.execute", sql, *args)
        return _Cursor(self.respond(self.name, sql, list(args[0]) if args else []))

    def extract_statements(self, query: str) -> Any:
        self.recorder.record(f"{self.name}.extract_statements", query)
        parts = [part.split()[0].upper() for part in query.split(";") if part.strip()]
        return [SimpleNamespace(type=SimpleNamespace(name=part)) for part in parts]

    def register(self, name: str, table: Any) -> None:
        self.recorder.record(f"{self.name}.register", name, table)

    def unregister(self, name: str) -> None:
        self.recorder.record(f"{self.name}.unregister", name)

    def close(self) -> None:
        self.recorder.record(f"{self.name}.close")


def _connector(recorder: _Recorder, name: str, respond: Responder) -> Callable[[], _Connection]:
    def connect() -> _Connection:
        recorder.record(f"{name}.connect")
        return _Connection(recorder, name, respond)

    return connect


def _similarity(left: list[float], right: list[float]) -> float:
    dot = sum(x * y for x, y in zip(left, right, strict=True))
    return dot / (math.sqrt(sum(x * x for x in left)) * math.sqrt(sum(y * y for y in right)))


class _World:
    """One scripted MotherDuck database behind the remote and the hybrid session.

    ``faults`` name what goes wrong: a statement that fails (raised as a DuckDB-named exception)
    or an answer that differs from MotherDuck's. The remote session refuses local files and the
    extension listing, as SaaS mode does, unless ``"no saas mode"`` is among them.
    """

    def __init__(self, faults: Sequence[str] = ()) -> None:
        self.faults = set(faults)
        self.vectors: list[tuple[int, list[float]]] = []

    def fail(self, fault: str, kind: str) -> None:
        if fault in self.faults:
            raise _error(kind, f"{fault} in {DATABASE}")

    def respond(self, session: str, sql: str, parameters: list[Any]) -> Answer:
        faults = self.faults
        if sql == "SELECT version(), md_version()":
            self.fail("version fails", "IOException")
            return ("version()", "md_version()"), [VERSIONS]
        if sql.startswith("SELECT count(*) FROM md_information_schema.databases "):
            self.fail("catalogue fails", "CatalogException")
            return ("count_star()",), [(0 if "database unlisted" in faults else 1,)]
        if sql.startswith("SELECT count(*) FROM read_csv("):
            self.fail("local file fails", "IOException")
            if session == "remote" and "no saas mode" not in faults:
                raise _error("PermissionException", "local file access is disabled")
            return ("count_star()",), [(0,)]
        if sql.startswith("SELECT extension_name, installed, loaded FROM duckdb_extensions()"):
            if session == "remote" or "extensions refused" in faults:
                raise _error("PermissionException", "extension listing is disabled")
            rows: list[tuple[Any, ...]] = [("ducklake", True, False), ("iceberg", False, False)]
            if "no extensions" in faults:
                rows = []
            return ("extension_name", "installed", "loaded"), rows
        if sql in {"BEGIN TRANSACTION", "ROLLBACK"}:
            return (), []
        if sql == "COMMIT":
            self.fail("commit fails", "TransactionException")
            return (), []
        if sql.startswith("CREATE OR REPLACE TABLE "):
            for name in ("dpl_probe_events", "dpl_probe_documents", "dpl_probe_facts"):
                if f'"{name}"' in sql:
                    self.fail(f"create {name} fails", "CatalogException")
            return (), []
        if sql.startswith("INSERT INTO "):
            if '"dpl_probe_vectors"' in sql:
                self.fail("vector insert fails", "ConversionException")
                pairs = zip(parameters[::2], parameters[1::2], strict=True)
                self.vectors = [(int(index), list(values)) for index, values in pairs]
            return (), []
        if sql.startswith("DROP TABLE IF EXISTS "):
            self.fail("drop fails", "CatalogException")
            return (), []
        if sql.startswith("SELECT id FROM "):
            ids = [1, 2, 3] if "rollback ignored" in faults else [2, 3]
            return ("id",), [(item,) for item in ids]
        if sql.startswith("SELECT id, json_extract_string(doc, '$.kind'), "):
            documents: list[tuple[Any, ...]] = [(1, "gdp", 7.5, 3), (2, "cpi", None, 0)]
            if "json differs" in faults:
                documents[1] = (2, "cpi", None, 1)
            return ("id", "kind", "value", "tags"), documents
        if sql.startswith("SELECT grp, count(*), sum(id) FROM "):
            groups: list[tuple[Any, ...]] = [
                (group, len(range(group, 100_000, 7)), sum(range(group, 100_000, 7)))
                for group in range(7)
            ]
            if "aggregates differ" in faults:
                groups[3] = (3, groups[3][1] - 1, groups[3][2])
            return ("grp", "count_star()", "sum(id)"), groups
        if sql.startswith("EXPLAIN "):
            joined = "__dpl_local_ids" in sql
            plan = HYBRID_PLAN if joined else REMOTE_PLAN
            if joined and "join runs remotely" in faults:
                plan = REMOTE_PLAN
            if not joined and "no remote operators" in faults:
                plan = LOCAL_PLAN
            return ("explain_key", "explain_value"), [("physical_plan", plan)]
        if sql.startswith("SELECT count(*) FROM __dpl_local_ids "):
            self.fail("join fails", "BinderException")
            return ("count_star()",), [(99 if "join loses rows" in faults else 100,)]
        if sql.startswith("SELECT id, embedding FROM "):
            stored: list[tuple[Any, ...]] = [(index, list(item)) for index, item in self.vectors]
            if "vectors differ" in faults:
                stored[3] = (3, [0.5] * 8)
            return ("id", "embedding"), stored
        if sql.startswith("SELECT id, array_cosine_similarity(embedding, "):
            self.fail("similarity fails", "BinderException")
            (query,) = parameters
            scored = sorted(
                ((index, _similarity(query, values)) for index, values in self.vectors),
                key=lambda pair: (-pair[1], pair[0]),
            )[:5]
            if "ranking differs" in faults:
                scored[0], scored[1] = scored[1], scored[0]
            if "scores differ" in faults:
                scored[2] = (scored[2][0], scored[2][1] + 1e-6)
            return ("id", "score"), [tuple(pair) for pair in scored]
        raise AssertionError(f"unexpected statement: {sql}")


class _Time:
    """A stand-in for :mod:`time` in the capabilities module: each reading is 1.2345 ms later."""

    def __init__(self) -> None:
        self.now = 100.0

    def perf_counter(self) -> float:
        self.now += 0.0012345
        return self.now


class _Arrow:
    """A recording stand-in for pyarrow: the type, array and table of the hybrid-join probe."""

    def __init__(self, recorder: _Recorder) -> None:
        self.recorder = recorder

    def importer(self, name: str) -> Any:
        self.recorder.record("import_module", name)
        return self

    def int64(self) -> _Shown:
        self.recorder.record("pa.int64")
        return _Shown("pa.int64()")

    def array(self, values: Sequence[Any], type: Any) -> _Shown:
        self.recorder.record("pa.array", values, type=type)
        return _Shown(f"<array of {len(values)}>", len(values))

    def table(self, columns: dict[str, _Shown]) -> _Shown:
        self.recorder.record("pa.table", columns)
        rows = {column.num_rows for column in columns.values()}
        (count,) = rows
        return _Shown(f"<arrow table of {count} rows>", count)


class _Vectors:
    """The vector helpers the capabilities module uses, recording each call."""

    def __init__(self, recorder: _Recorder, module: Any) -> None:
        self.recorder = recorder
        self.module = module

    def synthetic_vectors(self, *args: Any, **kwargs: Any) -> Any:
        self.recorder.record("vector.synthetic_vectors", *args, **kwargs)
        return self.module.synthetic_vectors(*args, **kwargs)

    def nearest(self, *args: Any, **kwargs: Any) -> Any:
        self.recorder.record("vector.nearest", *args, **kwargs)
        return self.module.nearest(*args, **kwargs)


def _fake_duckdb(recorder: _Recorder) -> SimpleNamespace:
    """A recording stand-in for the duckdb module: ``connect`` returns a recording connection."""

    def connect(target: str, *args: Any, **kwargs: Any) -> _Connection:
        recorder.record("duckdb.connect", target, *args, **kwargs)
        return _Connection(recorder, "local", _World().respond)

    return SimpleNamespace(connect=connect)


@contextmanager
def _instrumented(modules: Any, recorder: _Recorder) -> Iterator[None]:
    """The capabilities module's clock, pyarrow and vector helpers, and the engine's DuckDB,
    replaced by recording stand-ins; restored afterwards."""
    capabilities, engine = modules.capabilities, modules.engine
    saved = (capabilities.time, capabilities.import_module, capabilities.vector, engine._duckdb)
    duckdb = _fake_duckdb(recorder)
    capabilities.time = _Time()
    capabilities.import_module = _Arrow(recorder).importer
    capabilities.vector = _Vectors(recorder, saved[2])
    engine._duckdb = lambda: duckdb
    try:
        yield
    finally:
        capabilities.time, capabilities.import_module, capabilities.vector = saved[:3]
        engine._duckdb = saved[3]


def _settings(modules: Any, database: str = DATABASE, schema: str = SCHEMA) -> Any:
    settings = modules.settings
    return settings.MotherDuckSettings(
        token=settings.Secret(TOKEN),
        database=database,
        schema=schema,
        organization=None,
        sources={},
    )


def _sessions(modules: Any, recorder: _Recorder, respond: Responder) -> tuple[Any, Any]:
    """A remote and a hybrid ``AnalyticalEngine`` over recording connections."""
    engine = modules.engine
    remote = engine.AnalyticalEngine(engine.Policy.REMOTE, _connector(recorder, "remote", respond))
    hybrid = engine.AnalyticalEngine(engine.Policy.HYBRID, _connector(recorder, "hybrid", respond))
    return remote, hybrid


def motherduck_provider(model: Any) -> Any:
    """A provider equal to the documented MotherDuck Lite profile, in ``model``'s classes."""
    capability, evidence, quota = model.Capability, model.Evidence, model.Quota
    pricing = "https://motherduck.com/pricing/"
    billing = "https://motherduck.com/docs/about-motherduck/billing/pricing/"
    documented = (
        capability.RELATIONAL_SQL,
        capability.TRANSACTIONS,
        capability.COLUMNAR_ANALYTICS,
        capability.JSON_DOCUMENTS,
        capability.VECTOR_STORAGE,
        capability.VECTOR_SIMILARITY,
        capability.HYBRID_EXECUTION,
        capability.ICEBERG_TABLES,
        capability.DUCKLAKE_TABLES,
    )
    return model.Provider(
        provider_id="motherduck",
        supplier="MotherDuck",
        service="MotherDuck serverless DuckDB",
        plan="Lite",
        env_file=None,
        capabilities={
            **{item: evidence.DOCUMENTED for item in documented},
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
            quota(
                "compute",
                10,
                "cu-hours",
                "month",
                "organization",
                billing,
                "10 Compute Unit hours of Pulse per month.",
            ),
            quota("users", 3, "users", "instant", "organization", billing),
            quota("service-accounts", 2, "accounts", "instant", "organization", billing),
        ),
        spending_guard="",
        docs=pricing,
        category="analytical",
        engine="duckdb",
        status=model.ProviderStatus.INACTIVE,
    )


def _registries(model: Any) -> dict[str, dict[str, Any]]:
    """The registries reports are described under: the documented profile, a deployment's
    provider whose probes verified seven capabilities, nothing, and another provider only."""
    profile = motherduck_provider(model)
    capability, evidence = model.Capability, model.Evidence
    lakehouse = (capability.ICEBERG_TABLES, capability.DUCKLAKE_TABLES, capability.DOCUMENT_STORE)
    deployed = replace(
        profile,
        capabilities={
            item: value if item in lakehouse else evidence.VERIFIED
            for item, value in profile.capabilities.items()
        },
        status=model.ProviderStatus.OPERATIONAL,
    )
    return {
        "documented profile": {"motherduck": profile},
        "deployment's evidence": {"motherduck": deployed},
        "nothing registered": {},
        "another provider only": {"example-other": replace(profile, provider_id="example-other")},
    }


def _probe_outcome(probes: Any, name: str) -> Any:
    """What one probe method returned, each ``ProbeResult`` described."""
    result = getattr(probes, name)()
    if isinstance(result, list):
        return [item.describe() if hasattr(item, "describe") else item for item in result]
    return result.describe() if hasattr(result, "describe") else result


def _report(report: Any) -> str:
    return f"<CapabilityReport: {len(report.results)} results>"


# Capabilities: each probe against a scripted MotherDuck, one fault at a time.

PROBE_CASES: dict[str, tuple[str, tuple[str, ...]]] = {
    "relational": ("relational", ()),
    "relational, database unlisted": ("relational", ("database unlisted",)),
    "relational, catalogue fails": ("relational", ("catalogue fails",)),
    "transactions": ("transactions", ()),
    "transactions, rollback ignored": ("transactions", ("rollback ignored",)),
    "transactions, commit fails": ("transactions", ("commit fails",)),
    "json_documents": ("json_documents", ()),
    "json_documents, other values": ("json_documents", ("json differs",)),
    "json_documents, table refused": ("json_documents", ("create dpl_probe_documents fails",)),
    "columnar": ("columnar", ()),
    "columnar, aggregates differ": ("columnar", ("aggregates differ",)),
    "columnar, no remote operators": ("columnar", ("no remote operators",)),
    "columnar, table refused": ("columnar", ("create dpl_probe_facts fails",)),
    "hybrid_join": ("hybrid_join", ()),
    "hybrid_join, rows lost": ("hybrid_join", ("join loses rows",)),
    "hybrid_join, runs remotely": ("hybrid_join", ("join runs remotely",)),
    "hybrid_join, join fails": ("hybrid_join", ("join fails",)),
    "vectors": ("vectors", ()),
    "vectors, insert fails": ("vectors", ("vector insert fails",)),
    "vectors, stored vectors differ": ("vectors", ("vectors differ",)),
    "vectors, ranking differs": ("vectors", ("ranking differs",)),
    "vectors, scores differ": ("vectors", ("scores differ",)),
    "vectors, similarity fails": ("vectors", ("similarity fails",)),
    "policy_guards": ("policy_guards", ()),
    "policy_guards, no saas mode": ("policy_guards", ("no saas mode",)),
    "policy_guards, local file fails": ("policy_guards", ("local file fails",)),
    "lakehouse_extensions": ("lakehouse_extensions", ()),
    "lakehouse_extensions, refused": ("lakehouse_extensions", ("extensions refused",)),
    "lakehouse_extensions, none listed": ("lakehouse_extensions", ("no extensions",)),
    "cleanup": ("cleanup", ()),
    "cleanup, drop fails": ("cleanup", ("drop fails",)),
}
ODD = ('odd"db', "sch ema")
"""A database and schema whose names need quoting."""


def motherduck_probes(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """Every probe's calls, with their parameters, and its results, one fault at a time."""
    capabilities = modules.capabilities
    cases: dict[str, Any] = {}
    targets = {"": (DATABASE, SCHEMA), ", quoted names": ODD}
    for case, (probe, faults) in PROBE_CASES.items():
        for suffix, (database, schema) in targets.items():
            if suffix and probe not in {"cleanup", "relational"}:
                continue
            recorder = _Recorder()
            remote, hybrid = _sessions(modules, recorder, _World(faults).respond)
            probes = capabilities.Probes(_settings(modules, database, schema), remote, hybrid)
            with _instrumented(modules, recorder):
                recorder.step(partial(_probe_outcome, probes, probe))
            cases[case + suffix] = recorder.log
    for database, schema in ((DATABASE, SCHEMA), ODD):
        probes = capabilities.Probes(_settings(modules, database, schema), None, None)
        cases[f"table names {database!r} {schema!r}"] = [
            _described(partial(probes.table, name)) for name in capabilities.PROBE_TABLES
        ]
    return dict(_plain(cases))


# Capabilities: discover, the probe order, the cleanup and the reports it returns.

DISCOVER_CASES: dict[str, tuple[str, ...]] = {
    "every probe verified": (),
    "aggregates differ, so no hybrid join": ("aggregates differ",),
    "vector storage fails, so no similarity probe": ("vector insert fails",),
    "several probes fail": (
        "catalogue fails",
        "no saas mode",
        "json differs",
        "rollback ignored",
        "join runs remotely",
        "ranking differs",
    ),
    "extension listing refused": ("extensions refused",),
    "version query fails": ("version fails",),
    "cleanup fails": ("drop fails",),
}


def motherduck_discover(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """``discover``'s calls and the report it returned, described over the documented profile."""
    capabilities, engine = modules.capabilities, modules.engine
    cases: dict[str, Any] = {}
    for case, faults in DISCOVER_CASES.items():
        recorder = _Recorder()
        remote, hybrid = _sessions(modules, recorder, _World(faults).respond)
        with _instrumented(modules, recorder):
            found = recorder.step(
                partial(capabilities.discover, _settings(modules), remote, hybrid), _report
            )
        register(_registries(modules.model)["documented profile"])
        report = None if found is None else _described(found.describe)
        cases[case] = {"calls": recorder.log, "report": report}
    policy = engine.Policy
    pairings = {
        "remote and remote": (policy.REMOTE, policy.REMOTE),
        "hybrid and remote": (policy.HYBRID, policy.REMOTE),
        "local and hybrid": (policy.LOCAL, policy.HYBRID),
        "hybrid and hybrid": (policy.HYBRID, policy.HYBRID),
    }
    for case, (first, second) in pairings.items():
        recorder = _Recorder()
        respond = _World().respond
        one = engine.AnalyticalEngine(first, _connector(recorder, "first", respond))
        two = engine.AnalyticalEngine(second, _connector(recorder, "second", respond))
        with _instrumented(modules, recorder):
            recorder.step(partial(capabilities.discover, _settings(modules), one, two), _report)
        cases[f"engines: {case}"] = {"calls": recorder.log, "report": None}
    register({})
    return dict(_plain(cases))


# Capabilities: the reports, under each registry.


def motherduck_reports(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """A full report and a constructed one, described under each registry, and outcomes."""
    capabilities, model = modules.capabilities, modules.model
    capability = model.Capability
    registries = _registries(model)
    recorder = _Recorder()
    remote, hybrid = _sessions(modules, recorder, _World().respond)
    with _instrumented(modules, recorder):
        full = capabilities.discover(_settings(modules), remote, hybrid)
    report: dict[str, Any] = {}
    for label, registered in registries.items():
        register(registered)
        report[f"full report, {label}"] = _described(full.describe)
    result = capabilities.ProbeResult
    constructed = capabilities.CapabilityReport(
        (
            result(capability.RELATIONAL_SQL, "server-catalogue", "verified", "listed"),
            result(capability.HYBRID_EXECUTION, "local-policy-guard", "verified", "ok", None, 0.05),
            result(
                capability.HYBRID_EXECUTION,
                "remote-saas-isolation",
                "failed",
                "refused with IOException",
                None,
                12.3456,
            ),
            result(capability.VECTOR_INDEX, "example-index", "verified", "ok", None, 2.25),
            result(capability.DOCUMENT_STORE, "example-store", "skipped", "not run"),
            result(capability.CHANGE_STREAMS, "example-stream", "failed", "x", "IOException"),
        ),
        {"duckdb": "v2.0.1", "motherduck_extension": "v2.0.1-example"},
        {"client_lakehouse_extensions": {"error": "x", "error_kind": "PermissionException"}},
    )
    report["constructed report, outcomes"] = {
        item.value: constructed.outcome(item) for item in capability
    }
    report["constructed report, results"] = [repr(item) for item in constructed.results]
    for label, registered in registries.items():
        register(registered)
        report[f"constructed report, {label}"] = _described(constructed.describe)
    register(registries["documented profile"])
    empty = capabilities.CapabilityReport((), {}, {})
    report["empty report, documented profile"] = _described(empty.describe)
    register({})
    return dict(_plain(report))


# Vectors: the synthetic probe vectors, as the capabilities module seeds them.


def motherduck_vectors(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """The vector probes and a full ``discover``, with the module's own seed."""
    capabilities = modules.capabilities
    cases: dict[str, Any] = {}
    recorder = _Recorder()
    remote, hybrid = _sessions(modules, recorder, _World().respond)
    probes = capabilities.Probes(_settings(modules), remote, hybrid)
    with _instrumented(modules, recorder):
        recorder.step(partial(_probe_outcome, probes, "vectors"))
    cases["vector probes"] = recorder.log
    recorder = _Recorder()
    remote, hybrid = _sessions(modules, recorder, _World().respond)
    with _instrumented(modules, recorder):
        recorder.step(partial(capabilities.discover, _settings(modules), remote, hybrid), _report)
    cases["discover"] = recorder.log
    return dict(_plain(cases))


# Quota: the queries and the measurements and observations built from their answers.


class _Clock:
    """A stand-in for ``datetime`` in the quota module: ``now`` is :data:`NOW`, recorded."""

    def __init__(self, recorder: _Recorder) -> None:
        self.recorder = recorder

    def now(self, tz: Any = None) -> datetime:
        self.recorder.record("datetime.now", tz)
        return NOW


class _Usage:
    """``md_information_schema`` as the quota module reads it: each view answers one row, or
    raises when its answer is ``(kind, message)`` of an error."""

    def __init__(self, answers: dict[str, Any]) -> None:
        self.answers = answers

    def respond(self, session: str, sql: str, parameters: list[Any]) -> Answer:
        for view, answer in self.answers.items():
            if f"md_information_schema.{view} " in f"{sql} ":
                if isinstance(answer, dict):
                    raise _error(answer["kind"], answer["message"])
                return tuple(f"c{index}" for index in range(len(answer))), [tuple(answer)]
        raise AssertionError(f"unexpected statement: {sql}")


NOT_ON_PLAN = {
    "kind": "Error",
    "message": "MDExternalException: Query History is not available on your plan.",
}
QUOTA_CASES: dict[str, dict[str, Any]] = {
    "every figure": {
        "storage_info": (Decimal("7340032"), 2),
        "compute_usage": (Decimal("1.25"), 4, ["Standard", "Pulse"]),
        "query_history": (12, Decimal("3.14159"), 4096, 1024),
    },
    "Lite plan": {
        "storage_info": (12288, 1),
        "compute_usage": NOT_ON_PLAN,
        "query_history": NOT_ON_PLAN,
    },
    "storage refused": {
        "storage_info": {"kind": "CatalogException", "message": "storage_info is missing"},
        "compute_usage": (0.5, 1, ["Pulse"]),
        "query_history": {"kind": "PermissionException", "message": "query_history refused"},
    },
    "nothing readable": {
        "storage_info": {"kind": "IOException", "message": "connection reset"},
        "compute_usage": {"kind": "IOException", "message": "connection reset"},
        "query_history": {"kind": "IOException", "message": "connection reset"},
    },
    "no sessions this month": {
        "storage_info": (0, 0),
        "compute_usage": (0, 0, None),
        "query_history": (0, 0, 0, 0),
    },
    "float figures": {
        "storage_info": (1.5e10, 3),
        "compute_usage": (10.000001, 1, ["Jumbo", 1]),
        "query_history": (1, 0.0005, 0, 1),
    },
}


def motherduck_quota(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    """``measure`` and ``activity`` in a read-only remote session: every query, then every
    measurement, the observations and the activity report."""
    quota, engine = modules.quota, modules.engine
    cases: dict[str, Any] = {}
    for case, answers in QUOTA_CASES.items():
        recorder = _Recorder()
        connect = _connector(recorder, "remote", _Usage(answers).respond)
        session = engine.AnalyticalEngine(engine.Policy.REMOTE, connect, read_only=True)
        saved = quota.datetime
        quota.datetime = _Clock(recorder)
        try:
            measured = _described(partial(quota.measure, session))
        finally:
            quota.datetime = saved
        activity = _described(partial(quota.activity, session))
        if isinstance(measured, tuple):
            measurements, observations = measured
            measured = {
                "measurements": [repr(item) for item in measurements],
                "observations": observations,
            }
        cases[case] = {"calls": recorder.log, "measure": measured, "activity": activity}
    return dict(_plain(cases))


# The module constants: probe tables, sizes and the quota queries.


def motherduck_module(modules: Any, register: Callable[[Any], None]) -> dict[str, Any]:
    capabilities, quota = modules.capabilities, modules.quota
    names = (capabilities.EVENTS, capabilities.FACTS, capabilities.VECTORS, capabilities.DOCUMENTS)
    sizes = (capabilities.DIMENSIONS, capabilities.VECTOR_COUNT, capabilities.FACT_ROWS)
    constants = {
        "capabilities": [
            repr(names),
            repr(capabilities.PROBE_TABLES),
            repr(sizes),
            repr(capabilities.PROVIDER_ID),
            repr(get_args(capabilities.Status)),
            repr([item.__name__ for item in capabilities.ProbeMismatch.__mro__]),
        ],
        "quota": [quota.STORAGE_SQL, quota.ACTIVITY_SQL, quota.COMPUTE_SQL, quota.PROVIDER_ID],
    }
    return dict(_plain(constants))


SCENARIOS: dict[str, Callable[[Any, Callable[[Any], None]], dict[str, Any]]] = {
    "probes": motherduck_probes,
    "discover": motherduck_discover,
    "reports": motherduck_reports,
    "vectors": motherduck_vectors,
    "quota": motherduck_quota,
    "module": motherduck_module,
}


# relational(): the server catalogue lists the configured database (remote).
CATALOGUE_SQL = "SELECT count(*) FROM md_information_schema.databases WHERE name = ?"

# policy_guards(): a local file read that SaaS mode must refuse (remote).
SAAS_PROBE_SQL = "SELECT count(*) FROM read_csv('dpl-saas-mode-probe.csv')"

# json_documents(): the JSON table and its two documents (hybrid), read by path (remote).
DOCUMENTS_DDL = (
    'CREATE OR REPLACE TABLE "example_db"."main"."dpl_probe_documents" (id INTEGER, doc JSON)'
)
DOCUMENTS_INSERT_SQL = 'INSERT INTO "example_db"."main"."dpl_probe_documents" VALUES (1, ?), (2, ?)'
JSON_PATHS_SQL = (
    "SELECT id, json_extract_string(doc, '$.kind'), CAST(json_extract(doc, '$.nested.value') AS "
    "DOUBLE), json_array_length(doc, '$.tags') FROM "
    '"example_db"."main"."dpl_probe_documents" ORDER BY id'
)

# transactions(): a rolled-back and a committed insert (hybrid), read back (remote).
EVENTS_DDL = (
    'CREATE OR REPLACE TABLE "example_db"."main"."dpl_probe_events" (id INTEGER, step INTEGER)'
)
ROLLED_BACK_SQL = 'INSERT INTO "example_db"."main"."dpl_probe_events" VALUES (1, 1)'
COMMITTED_SQL = 'INSERT INTO "example_db"."main"."dpl_probe_events" VALUES (2, 1), (3, 2)'
EVENTS_SQL = 'SELECT id FROM "example_db"."main"."dpl_probe_events" ORDER BY id'

# columnar(): 100,000 rows built in MotherDuck, aggregated and explained (remote).
FACTS_DDL = (
    'CREATE OR REPLACE TABLE "example_db"."main"."dpl_probe_facts" AS SELECT i AS id, i % 7 '
    "AS grp, CAST(i AS DOUBLE) / 4 AS amount FROM range(100000) t(i)"
)
GROUPED_SQL = (
    'SELECT grp, count(*), sum(id) FROM "example_db"."main"."dpl_probe_facts" GROUP BY grp '
    "ORDER BY grp"
)
GROUPED_EXPLAIN_SQL = (
    'EXPLAIN SELECT grp, count(*), sum(id) FROM "example_db"."main"."dpl_probe_facts" GROUP '
    "BY grp ORDER BY grp"
)

# hybrid_join(): a registered Arrow table joined with the facts, and explained (hybrid).
JOIN_SQL = (
    'SELECT count(*) FROM __dpl_local_ids l JOIN "example_db"."main"."dpl_probe_facts" f USING (id)'
)
JOIN_EXPLAIN_SQL = (
    "EXPLAIN SELECT count(*) FROM __dpl_local_ids l JOIN "
    '"example_db"."main"."dpl_probe_facts" f USING (id)'
)

# vectors(): 64 vectors stored (hybrid), read back and ranked by cosine similarity (remote).
VECTORS_DDL = (
    'CREATE OR REPLACE TABLE "example_db"."main"."dpl_probe_vectors" (id INTEGER, embedding '
    "DOUBLE[8])"
)
VECTORS_INSERT_SQL = (
    'INSERT INTO "example_db"."main"."dpl_probe_vectors" VALUES (?, ?), (?, ?), (?, ?), (?, '
    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), "
    "(?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), "
    "(?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, "
    "?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), "
    "(?, ?), (?, ?), (?, ?)"
)
VECTORS_SQL = 'SELECT id, embedding FROM "example_db"."main"."dpl_probe_vectors"'
SIMILARITY_SQL = (
    "SELECT id, array_cosine_similarity(embedding, CAST(? AS DOUBLE[8])) AS score FROM "
    '"example_db"."main"."dpl_probe_vectors" ORDER BY score DESC, id LIMIT 5'
)

# lakehouse_extensions(): the client's iceberg and ducklake extensions (hybrid).
EXTENSIONS_SQL = (
    "SELECT extension_name, installed, loaded FROM duckdb_extensions() WHERE extension_name IN "
    "('iceberg', 'ducklake') ORDER BY extension_name"
)

# cleanup(): every probe table dropped, in this order (hybrid).
DROP_EVENTS_SQL = 'DROP TABLE IF EXISTS "example_db"."main"."dpl_probe_events"'
DROP_FACTS_SQL = 'DROP TABLE IF EXISTS "example_db"."main"."dpl_probe_facts"'
DROP_VECTORS_SQL = 'DROP TABLE IF EXISTS "example_db"."main"."dpl_probe_vectors"'
DROP_DOCUMENTS_SQL = 'DROP TABLE IF EXISTS "example_db"."main"."dpl_probe_documents"'

# The quota queries (read-only remote session): storage, compute and query history.
STORAGE_SQL = (
    "SELECT coalesce(sum(coalesce(active_bytes, 0) + coalesce(historical_bytes, 0) + "
    "coalesce(retained_for_clone_bytes, 0) + coalesce(failsafe_bytes, 0)), 0), count(*) FROM "
    "md_information_schema.storage_info"
)
COMPUTE_SQL = (
    "SELECT coalesce(sum(uptime_seconds * duckling_size_multiplier), 0) / 3600.0, count(*), "
    "list(DISTINCT duckling_size) FROM md_information_schema.compute_usage WHERE start_time >= "
    "date_trunc('month', now())"
)
ACTIVITY_SQL = (
    "SELECT count(*), coalesce(sum(epoch(execution_time)), 0), coalesce(sum(bytes_uploaded), 0), "
    "coalesce(sum(bytes_downloaded), 0) FROM md_information_schema.query_history WHERE start_time "
    ">= date_trunc('month', now())"
)

# The 64 vectors with LAB_SEED: the insert's parameters and the list ranked by nearest().
LAB_VECTOR_PARAMETERS = (
    "<7288 characters, sha256 1d5a79885845db38e83994553b24857a8de66fa109f817443be49f86c9850466, "
    "from '[0, [0.958984375, -0.0078125, 0.4453125, 0.275390625, 0.4667'>"
)
LAB_VECTORS = (
    "<7042 characters, sha256 2fcdb11279938eaab56f4613345cbcc8ba3a68b5d13656606ee70d197ac336bc, "
    "from '[(0.958984375, -0.0078125, 0.4453125, 0.275390625, 0.4667968'>"
)

# The same with the default VECTOR_SEED.
DEFAULT_VECTOR_PARAMETERS = (
    "<7309 characters, sha256 01c8fe80c0839beb937cb2032860960536a874e645f914aff43e50ac359a92fa, "
    "from '[0, [0.962890625, -0.033203125, -0.81640625, -0.349609375, -'>"
)
DEFAULT_VECTORS = (
    "<7063 characters, sha256 72e68c30c5e08d949a1aeecc405ed90a70a721b686fccfe0097263a99b2ff579, "
    "from '[(0.962890625, -0.033203125, -0.81640625, -0.349609375, -0.8'>"
)

# Frozen from the lab: {name: run(modules, register) for name, run in SCENARIOS.items()},
# here with VECTOR_SEED set to LAB_SEED.
LAB_FROZEN: dict[str, dict[str, Any]] = {
    "probes": {
        "relational": [
            "remote.connect()",
            f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
            (
                "returned {'capability': 'relational-sql', 'probe': 'server-catalogue', 'status': "
                "'verified', 'detail': 'the MotherDuck catalogue lists the configured database', "
                "'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "relational, quoted names": [
            "remote.connect()",
            f"remote.execute({CATALOGUE_SQL!r}, ['odd\"db'])",
            (
                "returned {'capability': 'relational-sql', 'probe': 'server-catalogue', 'status': "
                "'verified', 'detail': 'the MotherDuck catalogue lists the configured database', "
                "'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "relational, database unlisted": [
            "remote.connect()",
            f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
            (
                "returned {'capability': 'relational-sql', 'probe': 'server-catalogue', 'status': "
                "'failed', 'detail': 'MotherDuck does not list the configured database', "
                "'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "relational, database unlisted, quoted names": [
            "remote.connect()",
            f"remote.execute({CATALOGUE_SQL!r}, ['odd\"db'])",
            (
                "returned {'capability': 'relational-sql', 'probe': 'server-catalogue', 'status': "
                "'failed', 'detail': 'MotherDuck does not list the configured database', "
                "'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "relational, catalogue fails": [
            "remote.connect()",
            f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
            (
                "returned {'capability': 'relational-sql', 'probe': 'server-catalogue', 'status': "
                "'failed', 'detail': 'a catalog object is missing or already exists', "
                "'error_kind': 'CatalogException', 'elapsed_ms': 1.2}"
            ),
        ],
        "relational, catalogue fails, quoted names": [
            "remote.connect()",
            f"remote.execute({CATALOGUE_SQL!r}, ['odd\"db'])",
            (
                "returned {'capability': 'relational-sql', 'probe': 'server-catalogue', 'status': "
                "'failed', 'detail': 'a catalog object is missing or already exists', "
                "'error_kind': 'CatalogException', 'elapsed_ms': 1.2}"
            ),
        ],
        "transactions": [
            "hybrid.connect()",
            f"hybrid.execute({EVENTS_DDL!r}, [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
            "hybrid.execute('ROLLBACK', [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({COMMITTED_SQL!r}, [])",
            "hybrid.execute('COMMIT', [])",
            "remote.connect()",
            f"remote.execute({EVENTS_SQL!r}, [])",
            (
                "returned {'capability': 'transactions', 'probe': 'rollback-and-commit', "
                "'status': 'verified', 'detail': 'a rollback left nothing; a two-row commit was "
                "visible to another session', 'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "transactions, rollback ignored": [
            "hybrid.connect()",
            f"hybrid.execute({EVENTS_DDL!r}, [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
            "hybrid.execute('ROLLBACK', [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({COMMITTED_SQL!r}, [])",
            "hybrid.execute('COMMIT', [])",
            "remote.connect()",
            f"remote.execute({EVENTS_SQL!r}, [])",
            (
                "returned {'capability': 'transactions', 'probe': 'rollback-and-commit', "
                "'status': 'failed', 'detail': 'committed and rolled-back writes differ from "
                "expectation', 'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "transactions, commit fails": [
            "hybrid.connect()",
            f"hybrid.execute({EVENTS_DDL!r}, [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
            "hybrid.execute('ROLLBACK', [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({COMMITTED_SQL!r}, [])",
            "hybrid.execute('COMMIT', [])",
            (
                "returned {'capability': 'transactions', 'probe': 'rollback-and-commit', "
                "'status': 'failed', 'detail': 'a transaction conflict occurred', 'error_kind': "
                "'TransactionException', 'elapsed_ms': 1.2}"
            ),
        ],
        "json_documents": [
            "hybrid.connect()",
            f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
            (
                f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": [1, '
                '2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": []}\'])'
            ),
            "remote.connect()",
            f"remote.execute({JSON_PATHS_SQL!r}, [])",
            (
                "returned {'capability': 'json-documents', 'probe': 'json-column', 'status': "
                "'verified', 'detail': 'JSON documents stored in a MotherDuck table and queried "
                "by path', 'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "json_documents, other values": [
            "hybrid.connect()",
            f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
            (
                f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": [1, '
                '2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": []}\'])'
            ),
            "remote.connect()",
            f"remote.execute({JSON_PATHS_SQL!r}, [])",
            (
                "returned {'capability': 'json-documents', 'probe': 'json-column', 'status': "
                "'failed', 'detail': 'JSON paths returned other values', 'error_kind': None, "
                "'elapsed_ms': 1.2}"
            ),
        ],
        "json_documents, table refused": [
            "hybrid.connect()",
            f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
            (
                "returned {'capability': 'json-documents', 'probe': 'json-column', 'status': "
                "'failed', 'detail': 'a catalog object is missing or already exists', "
                "'error_kind': 'CatalogException', 'elapsed_ms': 1.2}"
            ),
        ],
        "columnar": [
            "remote.connect()",
            f"remote.execute({FACTS_DDL!r}, [])",
            f"remote.execute({GROUPED_SQL!r}, [])",
            f"remote.extract_statements({GROUPED_SQL!r})",
            f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
            (
                "returned {'capability': 'columnar-analytics', 'probe': 'grouped-aggregate', "
                "'status': 'verified', 'detail': 'grouped aggregate over 100,000 rows; remote "
                "operators: Hash Group By, Seq Scan', 'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "columnar, aggregates differ": [
            "remote.connect()",
            f"remote.execute({FACTS_DDL!r}, [])",
            f"remote.execute({GROUPED_SQL!r}, [])",
            (
                "returned {'capability': 'columnar-analytics', 'probe': 'grouped-aggregate', "
                "'status': 'failed', 'detail': 'grouped aggregates differ', 'error_kind': None, "
                "'elapsed_ms': 1.2}"
            ),
        ],
        "columnar, no remote operators": [
            "remote.connect()",
            f"remote.execute({FACTS_DDL!r}, [])",
            f"remote.execute({GROUPED_SQL!r}, [])",
            f"remote.extract_statements({GROUPED_SQL!r})",
            f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
            (
                "returned {'capability': 'columnar-analytics', 'probe': 'grouped-aggregate', "
                "'status': 'failed', 'detail': 'the plan shows no MotherDuck (R) operators', "
                "'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "columnar, table refused": [
            "remote.connect()",
            f"remote.execute({FACTS_DDL!r}, [])",
            (
                "returned {'capability': 'columnar-analytics', 'probe': 'grouped-aggregate', "
                "'status': 'failed', 'detail': 'a catalog object is missing or already exists', "
                "'error_kind': 'CatalogException', 'elapsed_ms': 1.2}"
            ),
        ],
        "hybrid_join": [
            "import_module('pyarrow')",
            "pa.int64()",
            "pa.array(range(0, 100000, 1000), type=pa.int64())",
            "pa.table({'id': <array of 100>})",
            "hybrid.connect()",
            "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
            f"hybrid.execute({JOIN_SQL!r}, [])",
            f"hybrid.extract_statements({JOIN_SQL!r})",
            f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
            "hybrid.unregister('__dpl_local_ids')",
            (
                "returned {'capability': 'hybrid-execution', 'probe': 'local-remote-join', "
                "'status': 'verified', 'detail': 'a local Arrow table joined a MotherDuck table "
                "(100 rows; plan: local and remote)', 'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "hybrid_join, rows lost": [
            "import_module('pyarrow')",
            "pa.int64()",
            "pa.array(range(0, 100000, 1000), type=pa.int64())",
            "pa.table({'id': <array of 100>})",
            "hybrid.connect()",
            "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
            f"hybrid.execute({JOIN_SQL!r}, [])",
            f"hybrid.extract_statements({JOIN_SQL!r})",
            f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
            "hybrid.unregister('__dpl_local_ids')",
            (
                "returned {'capability': 'hybrid-execution', 'probe': 'local-remote-join', "
                "'status': 'failed', 'detail': 'the local-to-remote join lost rows', "
                "'error_kind': None, 'elapsed_ms': 1.2}"
            ),
        ],
        "hybrid_join, runs remotely": [
            "import_module('pyarrow')",
            "pa.int64()",
            "pa.array(range(0, 100000, 1000), type=pa.int64())",
            "pa.table({'id': <array of 100>})",
            "hybrid.connect()",
            "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
            f"hybrid.execute({JOIN_SQL!r}, [])",
            f"hybrid.extract_statements({JOIN_SQL!r})",
            f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
            "hybrid.unregister('__dpl_local_ids')",
            (
                "returned {'capability': 'hybrid-execution', 'probe': 'local-remote-join', "
                "'status': 'failed', 'detail': 'the join plan runs remote', 'error_kind': None, "
                "'elapsed_ms': 1.2}"
            ),
        ],
        "hybrid_join, join fails": [
            "import_module('pyarrow')",
            "pa.int64()",
            "pa.array(range(0, 100000, 1000), type=pa.int64())",
            "pa.table({'id': <array of 100>})",
            "hybrid.connect()",
            "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
            f"hybrid.execute({JOIN_SQL!r}, [])",
            "hybrid.unregister('__dpl_local_ids')",
            (
                "returned {'capability': 'hybrid-execution', 'probe': 'local-remote-join', "
                "'status': 'failed', 'detail': 'binding failed (unknown name or type mismatch)', "
                "'error_kind': 'BinderException', 'elapsed_ms': 1.2}"
            ),
        ],
        "vectors": [
            "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
            "hybrid.connect()",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
            "remote.connect()",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
            ),
            (
                "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, 0.466796875, "
                f"-0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '64 synthetic DOUBLE[8] vectors round-tripped exactly', "
                "'error_kind': None, 'elapsed_ms': 1.2}, {'capability': 'vector-similarity', "
                "'probe': 'array-cosine', 'status': 'verified', 'detail': "
                "'array_cosine_similarity top-5 matches Python to 1e-9', 'error_kind': None, "
                "'elapsed_ms': 1.2}]"
            ),
        ],
        "vectors, insert fails": [
            "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
            "hybrid.connect()",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'failed', 'detail': 'a value could not be converted', 'error_kind': "
                "'ConversionException', 'elapsed_ms': 1.2}]"
            ),
        ],
        "vectors, stored vectors differ": [
            "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
            "hybrid.connect()",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
            "remote.connect()",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'failed', 'detail': 'stored vectors differ from the source', 'error_kind': None, "
                "'elapsed_ms': 1.2}]"
            ),
        ],
        "vectors, ranking differs": [
            "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
            "hybrid.connect()",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
            "remote.connect()",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
            ),
            (
                "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, 0.466796875, "
                f"-0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '64 synthetic DOUBLE[8] vectors round-tripped exactly', "
                "'error_kind': None, 'elapsed_ms': 1.2}, {'capability': 'vector-similarity', "
                "'probe': 'array-cosine', 'status': 'failed', 'detail': 'the query vector was not "
                "ranked first', 'error_kind': None, 'elapsed_ms': 1.2}]"
            ),
        ],
        "vectors, scores differ": [
            "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
            "hybrid.connect()",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
            "remote.connect()",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
            ),
            (
                "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, 0.466796875, "
                f"-0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '64 synthetic DOUBLE[8] vectors round-tripped exactly', "
                "'error_kind': None, 'elapsed_ms': 1.2}, {'capability': 'vector-similarity', "
                "'probe': 'array-cosine', 'status': 'failed', 'detail': 'cosine scores differ "
                "from the exact computation', 'error_kind': None, 'elapsed_ms': 1.2}]"
            ),
        ],
        "vectors, similarity fails": [
            "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
            "hybrid.connect()",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
            "remote.connect()",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '64 synthetic DOUBLE[8] vectors round-tripped exactly', "
                "'error_kind': None, 'elapsed_ms': 1.2}, {'capability': 'vector-similarity', "
                "'probe': 'array-cosine', 'status': 'failed', 'detail': 'binding failed (unknown "
                "name or type mismatch)', 'error_kind': 'BinderException', 'elapsed_ms': 1.2}]"
            ),
        ],
        "policy_guards": [
            "remote.connect()",
            f"remote.execute({SAAS_PROBE_SQL!r}, [])",
            (
                "returned [{'capability': 'hybrid-execution', 'probe': 'local-policy-guard', "
                "'status': 'verified', 'detail': 'the local policy refused a MotherDuck attach "
                "before execution', 'error_kind': None, 'elapsed_ms': 1.2}, {'capability': "
                "'hybrid-execution', 'probe': 'remote-saas-isolation', 'status': 'verified', "
                "'detail': 'SaaS mode refused a local file read (PermissionException)', "
                "'error_kind': None, 'elapsed_ms': 1.2}]"
            ),
        ],
        "policy_guards, no saas mode": [
            "remote.connect()",
            f"remote.execute({SAAS_PROBE_SQL!r}, [])",
            (
                "returned [{'capability': 'hybrid-execution', 'probe': 'local-policy-guard', "
                "'status': 'verified', 'detail': 'the local policy refused a MotherDuck attach "
                "before execution', 'error_kind': None, 'elapsed_ms': 1.2}, {'capability': "
                "'hybrid-execution', 'probe': 'remote-saas-isolation', 'status': 'failed', "
                "'detail': 'the remote policy read a local file', 'error_kind': None, "
                "'elapsed_ms': 1.2}]"
            ),
        ],
        "policy_guards, local file fails": [
            "remote.connect()",
            f"remote.execute({SAAS_PROBE_SQL!r}, [])",
            (
                "returned [{'capability': 'hybrid-execution', 'probe': 'local-policy-guard', "
                "'status': 'verified', 'detail': 'the local policy refused a MotherDuck attach "
                "before execution', 'error_kind': None, 'elapsed_ms': 1.2}, {'capability': "
                "'hybrid-execution', 'probe': 'remote-saas-isolation', 'status': 'failed', "
                "'detail': 'refused with IOException', 'error_kind': None, 'elapsed_ms': 1.2}]"
            ),
        ],
        "lakehouse_extensions": [
            "hybrid.connect()",
            f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
            (
                "returned {'ducklake': {'installed': True, 'loaded': False}, 'iceberg': "
                "{'installed': False, 'loaded': False}}"
            ),
        ],
        "lakehouse_extensions, refused": [
            "hybrid.connect()",
            f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
            (
                "returned {'error': 'the operation is not permitted under this policy', "
                "'error_kind': 'PermissionException'}"
            ),
        ],
        "lakehouse_extensions, none listed": [
            "hybrid.connect()",
            f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
            "returned {}",
        ],
        "cleanup": [
            "hybrid.connect()",
            f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
            f"hybrid.execute({DROP_FACTS_SQL!r}, [])",
            f"hybrid.execute({DROP_VECTORS_SQL!r}, [])",
            f"hybrid.execute({DROP_DOCUMENTS_SQL!r}, [])",
            (
                "returned ['dpl_probe_events', 'dpl_probe_facts', 'dpl_probe_vectors', "
                "'dpl_probe_documents']"
            ),
        ],
        "cleanup, quoted names": [
            "hybrid.connect()",
            ('hybrid.execute(\'DROP TABLE IF EXISTS "odd""db"."sch ema"."dpl_probe_events"\', [])'),
            ('hybrid.execute(\'DROP TABLE IF EXISTS "odd""db"."sch ema"."dpl_probe_facts"\', [])'),
            (
                'hybrid.execute(\'DROP TABLE IF EXISTS "odd""db"."sch '
                'ema"."dpl_probe_vectors"\', [])'
            ),
            (
                'hybrid.execute(\'DROP TABLE IF EXISTS "odd""db"."sch '
                'ema"."dpl_probe_documents"\', [])'
            ),
            (
                "returned ['dpl_probe_events', 'dpl_probe_facts', 'dpl_probe_vectors', "
                "'dpl_probe_documents']"
            ),
        ],
        "cleanup, drop fails": [
            "hybrid.connect()",
            f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
            (
                "raised AnalyticalError: execute failed under the hybrid policy: a catalog object "
                "is missing or already exists (CatalogException)."
            ),
        ],
        "cleanup, drop fails, quoted names": [
            "hybrid.connect()",
            ('hybrid.execute(\'DROP TABLE IF EXISTS "odd""db"."sch ema"."dpl_probe_events"\', [])'),
            (
                "raised AnalyticalError: execute failed under the hybrid policy: a catalog object "
                "is missing or already exists (CatalogException)."
            ),
        ],
        "table names 'example_db' 'main'": [
            '"example_db"."main"."dpl_probe_events"',
            '"example_db"."main"."dpl_probe_facts"',
            '"example_db"."main"."dpl_probe_vectors"',
            '"example_db"."main"."dpl_probe_documents"',
        ],
        "table names 'odd\"db' 'sch ema'": [
            '"odd""db"."sch ema"."dpl_probe_events"',
            '"odd""db"."sch ema"."dpl_probe_facts"',
            '"odd""db"."sch ema"."dpl_probe_vectors"',
            '"odd""db"."sch ema"."dpl_probe_documents"',
        ],
    },
    "discover": {
        "every probe verified": {
            "calls": [
                "remote.connect()",
                "remote.execute('SELECT version(), md_version()', [])",
                f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
                f"remote.execute({SAAS_PROBE_SQL!r}, [])",
                "hybrid.connect()",
                f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
                (
                    f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": '
                    '[1, 2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": '
                    "[]}'])"
                ),
                f"remote.execute({JSON_PATHS_SQL!r}, [])",
                f"hybrid.execute({EVENTS_DDL!r}, [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
                "hybrid.execute('ROLLBACK', [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({COMMITTED_SQL!r}, [])",
                "hybrid.execute('COMMIT', [])",
                f"remote.execute({EVENTS_SQL!r}, [])",
                f"remote.execute({FACTS_DDL!r}, [])",
                f"remote.execute({GROUPED_SQL!r}, [])",
                f"remote.extract_statements({GROUPED_SQL!r})",
                f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
                "import_module('pyarrow')",
                "pa.int64()",
                "pa.array(range(0, 100000, 1000), type=pa.int64())",
                "pa.table({'id': <array of 100>})",
                "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
                f"hybrid.execute({JOIN_SQL!r}, [])",
                f"hybrid.extract_statements({JOIN_SQL!r})",
                f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
                "hybrid.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
                f"hybrid.execute({VECTORS_DDL!r}, [])",
                f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
                f"remote.execute({VECTORS_SQL!r}, [])",
                (
                    f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                    "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
                ),
                (
                    "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, "
                    f"0.466796875, -0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, "
                    "'cosine')"
                ),
                f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
                f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
                f"hybrid.execute({DROP_FACTS_SQL!r}, [])",
                f"hybrid.execute({DROP_VECTORS_SQL!r}, [])",
                f"hybrid.execute({DROP_DOCUMENTS_SQL!r}, [])",
                "returned <CapabilityReport: 9 results>",
            ],
            "report": {
                "provider": "motherduck",
                "server": {
                    "duckdb": "v2.0.1",
                    "motherduck_extension": "v2.0.1-example",
                },
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "document-store": {
                        "documented": "unsupported",
                        "probe": "skipped",
                    },
                    "hybrid-execution": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "iceberg-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                    "ducklake-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "server-catalogue",
                        "status": "verified",
                        "detail": "the MotherDuck catalogue lists the configured database",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-policy-guard",
                        "status": "verified",
                        "detail": "the local policy refused a MotherDuck attach before execution",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "remote-saas-isolation",
                        "status": "verified",
                        "detail": "SaaS mode refused a local file read (PermissionException)",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-column",
                        "status": "verified",
                        "detail": (
                            "JSON documents stored in a MotherDuck table and queried by path"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "transactions",
                        "probe": "rollback-and-commit",
                        "status": "verified",
                        "detail": (
                            "a rollback left nothing; a two-row commit was visible to another "
                            "session"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "columnar-analytics",
                        "probe": "grouped-aggregate",
                        "status": "verified",
                        "detail": (
                            "grouped aggregate over 100,000 rows; remote operators: Hash Group "
                            "By, Seq Scan"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-remote-join",
                        "status": "verified",
                        "detail": (
                            "a local Arrow table joined a MotherDuck table (100 rows; plan: local "
                            "and remote)"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "verified",
                        "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "array-cosine",
                        "status": "verified",
                        "detail": "array_cosine_similarity top-5 matches Python to 1e-9",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                ],
                "investigations": {
                    "client_lakehouse_extensions": {
                        "ducklake": {
                            "installed": True,
                            "loaded": False,
                        },
                        "iceberg": {
                            "installed": False,
                            "loaded": False,
                        },
                    },
                    "ducklake": (
                        "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not provisioned"
                    ),
                    "iceberg": (
                        "documented (iceberg_scan, REST catalogues); no R2 secret in MotherDuck"
                    ),
                },
            },
        },
        "aggregates differ, so no hybrid join": {
            "calls": [
                "remote.connect()",
                "remote.execute('SELECT version(), md_version()', [])",
                f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
                f"remote.execute({SAAS_PROBE_SQL!r}, [])",
                "hybrid.connect()",
                f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
                (
                    f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": '
                    '[1, 2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": '
                    "[]}'])"
                ),
                f"remote.execute({JSON_PATHS_SQL!r}, [])",
                f"hybrid.execute({EVENTS_DDL!r}, [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
                "hybrid.execute('ROLLBACK', [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({COMMITTED_SQL!r}, [])",
                "hybrid.execute('COMMIT', [])",
                f"remote.execute({EVENTS_SQL!r}, [])",
                f"remote.execute({FACTS_DDL!r}, [])",
                f"remote.execute({GROUPED_SQL!r}, [])",
                "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
                f"hybrid.execute({VECTORS_DDL!r}, [])",
                f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
                f"remote.execute({VECTORS_SQL!r}, [])",
                (
                    f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                    "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
                ),
                (
                    "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, "
                    f"0.466796875, -0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, "
                    "'cosine')"
                ),
                f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
                f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
                f"hybrid.execute({DROP_FACTS_SQL!r}, [])",
                f"hybrid.execute({DROP_VECTORS_SQL!r}, [])",
                f"hybrid.execute({DROP_DOCUMENTS_SQL!r}, [])",
                "returned <CapabilityReport: 8 results>",
            ],
            "report": {
                "provider": "motherduck",
                "server": {
                    "duckdb": "v2.0.1",
                    "motherduck_extension": "v2.0.1-example",
                },
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "probe": "failed",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "document-store": {
                        "documented": "unsupported",
                        "probe": "skipped",
                    },
                    "hybrid-execution": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "iceberg-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                    "ducklake-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "server-catalogue",
                        "status": "verified",
                        "detail": "the MotherDuck catalogue lists the configured database",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-policy-guard",
                        "status": "verified",
                        "detail": "the local policy refused a MotherDuck attach before execution",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "remote-saas-isolation",
                        "status": "verified",
                        "detail": "SaaS mode refused a local file read (PermissionException)",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-column",
                        "status": "verified",
                        "detail": (
                            "JSON documents stored in a MotherDuck table and queried by path"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "transactions",
                        "probe": "rollback-and-commit",
                        "status": "verified",
                        "detail": (
                            "a rollback left nothing; a two-row commit was visible to another "
                            "session"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "columnar-analytics",
                        "probe": "grouped-aggregate",
                        "status": "failed",
                        "detail": "grouped aggregates differ",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "verified",
                        "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "array-cosine",
                        "status": "verified",
                        "detail": "array_cosine_similarity top-5 matches Python to 1e-9",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                ],
                "investigations": {
                    "client_lakehouse_extensions": {
                        "ducklake": {
                            "installed": True,
                            "loaded": False,
                        },
                        "iceberg": {
                            "installed": False,
                            "loaded": False,
                        },
                    },
                    "ducklake": (
                        "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not provisioned"
                    ),
                    "iceberg": (
                        "documented (iceberg_scan, REST catalogues); no R2 secret in MotherDuck"
                    ),
                },
            },
        },
        "vector storage fails, so no similarity probe": {
            "calls": [
                "remote.connect()",
                "remote.execute('SELECT version(), md_version()', [])",
                f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
                f"remote.execute({SAAS_PROBE_SQL!r}, [])",
                "hybrid.connect()",
                f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
                (
                    f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": '
                    '[1, 2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": '
                    "[]}'])"
                ),
                f"remote.execute({JSON_PATHS_SQL!r}, [])",
                f"hybrid.execute({EVENTS_DDL!r}, [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
                "hybrid.execute('ROLLBACK', [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({COMMITTED_SQL!r}, [])",
                "hybrid.execute('COMMIT', [])",
                f"remote.execute({EVENTS_SQL!r}, [])",
                f"remote.execute({FACTS_DDL!r}, [])",
                f"remote.execute({GROUPED_SQL!r}, [])",
                f"remote.extract_statements({GROUPED_SQL!r})",
                f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
                "import_module('pyarrow')",
                "pa.int64()",
                "pa.array(range(0, 100000, 1000), type=pa.int64())",
                "pa.table({'id': <array of 100>})",
                "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
                f"hybrid.execute({JOIN_SQL!r}, [])",
                f"hybrid.extract_statements({JOIN_SQL!r})",
                f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
                "hybrid.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
                f"hybrid.execute({VECTORS_DDL!r}, [])",
                f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
                f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
                f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
                f"hybrid.execute({DROP_FACTS_SQL!r}, [])",
                f"hybrid.execute({DROP_VECTORS_SQL!r}, [])",
                f"hybrid.execute({DROP_DOCUMENTS_SQL!r}, [])",
                "returned <CapabilityReport: 8 results>",
            ],
            "report": {
                "provider": "motherduck",
                "server": {
                    "duckdb": "v2.0.1",
                    "motherduck_extension": "v2.0.1-example",
                },
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "probe": "failed",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                    "document-store": {
                        "documented": "unsupported",
                        "probe": "skipped",
                    },
                    "hybrid-execution": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "iceberg-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                    "ducklake-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "server-catalogue",
                        "status": "verified",
                        "detail": "the MotherDuck catalogue lists the configured database",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-policy-guard",
                        "status": "verified",
                        "detail": "the local policy refused a MotherDuck attach before execution",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "remote-saas-isolation",
                        "status": "verified",
                        "detail": "SaaS mode refused a local file read (PermissionException)",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-column",
                        "status": "verified",
                        "detail": (
                            "JSON documents stored in a MotherDuck table and queried by path"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "transactions",
                        "probe": "rollback-and-commit",
                        "status": "verified",
                        "detail": (
                            "a rollback left nothing; a two-row commit was visible to another "
                            "session"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "columnar-analytics",
                        "probe": "grouped-aggregate",
                        "status": "verified",
                        "detail": (
                            "grouped aggregate over 100,000 rows; remote operators: Hash Group "
                            "By, Seq Scan"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-remote-join",
                        "status": "verified",
                        "detail": (
                            "a local Arrow table joined a MotherDuck table (100 rows; plan: local "
                            "and remote)"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "failed",
                        "detail": "a value could not be converted",
                        "error_kind": "ConversionException",
                        "elapsed_ms": 1.2,
                    },
                ],
                "investigations": {
                    "client_lakehouse_extensions": {
                        "ducklake": {
                            "installed": True,
                            "loaded": False,
                        },
                        "iceberg": {
                            "installed": False,
                            "loaded": False,
                        },
                    },
                    "ducklake": (
                        "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not provisioned"
                    ),
                    "iceberg": (
                        "documented (iceberg_scan, REST catalogues); no R2 secret in MotherDuck"
                    ),
                },
            },
        },
        "several probes fail": {
            "calls": [
                "remote.connect()",
                "remote.execute('SELECT version(), md_version()', [])",
                f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
                f"remote.execute({SAAS_PROBE_SQL!r}, [])",
                "hybrid.connect()",
                f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
                (
                    f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": '
                    '[1, 2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": '
                    "[]}'])"
                ),
                f"remote.execute({JSON_PATHS_SQL!r}, [])",
                f"hybrid.execute({EVENTS_DDL!r}, [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
                "hybrid.execute('ROLLBACK', [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({COMMITTED_SQL!r}, [])",
                "hybrid.execute('COMMIT', [])",
                f"remote.execute({EVENTS_SQL!r}, [])",
                f"remote.execute({FACTS_DDL!r}, [])",
                f"remote.execute({GROUPED_SQL!r}, [])",
                f"remote.extract_statements({GROUPED_SQL!r})",
                f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
                "import_module('pyarrow')",
                "pa.int64()",
                "pa.array(range(0, 100000, 1000), type=pa.int64())",
                "pa.table({'id': <array of 100>})",
                "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
                f"hybrid.execute({JOIN_SQL!r}, [])",
                f"hybrid.extract_statements({JOIN_SQL!r})",
                f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
                "hybrid.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
                f"hybrid.execute({VECTORS_DDL!r}, [])",
                f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
                f"remote.execute({VECTORS_SQL!r}, [])",
                (
                    f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                    "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
                ),
                (
                    "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, "
                    f"0.466796875, -0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, "
                    "'cosine')"
                ),
                f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
                f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
                f"hybrid.execute({DROP_FACTS_SQL!r}, [])",
                f"hybrid.execute({DROP_VECTORS_SQL!r}, [])",
                f"hybrid.execute({DROP_DOCUMENTS_SQL!r}, [])",
                "returned <CapabilityReport: 9 results>",
            ],
            "report": {
                "provider": "motherduck",
                "server": {
                    "duckdb": "v2.0.1",
                    "motherduck_extension": "v2.0.1-example",
                },
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "probe": "failed",
                    },
                    "transactions": {
                        "documented": "documented",
                        "probe": "failed",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "probe": "failed",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "probe": "failed",
                    },
                    "document-store": {
                        "documented": "unsupported",
                        "probe": "skipped",
                    },
                    "hybrid-execution": {
                        "documented": "documented",
                        "probe": "failed",
                    },
                    "iceberg-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                    "ducklake-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "server-catalogue",
                        "status": "failed",
                        "detail": "a catalog object is missing or already exists",
                        "error_kind": "CatalogException",
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-policy-guard",
                        "status": "verified",
                        "detail": "the local policy refused a MotherDuck attach before execution",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "remote-saas-isolation",
                        "status": "failed",
                        "detail": "the remote policy read a local file",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-column",
                        "status": "failed",
                        "detail": "JSON paths returned other values",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "transactions",
                        "probe": "rollback-and-commit",
                        "status": "failed",
                        "detail": "committed and rolled-back writes differ from expectation",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "columnar-analytics",
                        "probe": "grouped-aggregate",
                        "status": "verified",
                        "detail": (
                            "grouped aggregate over 100,000 rows; remote operators: Hash Group "
                            "By, Seq Scan"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-remote-join",
                        "status": "failed",
                        "detail": "the join plan runs remote",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "verified",
                        "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "array-cosine",
                        "status": "failed",
                        "detail": "the query vector was not ranked first",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                ],
                "investigations": {
                    "client_lakehouse_extensions": {
                        "ducklake": {
                            "installed": True,
                            "loaded": False,
                        },
                        "iceberg": {
                            "installed": False,
                            "loaded": False,
                        },
                    },
                    "ducklake": (
                        "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not provisioned"
                    ),
                    "iceberg": (
                        "documented (iceberg_scan, REST catalogues); no R2 secret in MotherDuck"
                    ),
                },
            },
        },
        "extension listing refused": {
            "calls": [
                "remote.connect()",
                "remote.execute('SELECT version(), md_version()', [])",
                f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
                f"remote.execute({SAAS_PROBE_SQL!r}, [])",
                "hybrid.connect()",
                f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
                (
                    f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": '
                    '[1, 2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": '
                    "[]}'])"
                ),
                f"remote.execute({JSON_PATHS_SQL!r}, [])",
                f"hybrid.execute({EVENTS_DDL!r}, [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
                "hybrid.execute('ROLLBACK', [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({COMMITTED_SQL!r}, [])",
                "hybrid.execute('COMMIT', [])",
                f"remote.execute({EVENTS_SQL!r}, [])",
                f"remote.execute({FACTS_DDL!r}, [])",
                f"remote.execute({GROUPED_SQL!r}, [])",
                f"remote.extract_statements({GROUPED_SQL!r})",
                f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
                "import_module('pyarrow')",
                "pa.int64()",
                "pa.array(range(0, 100000, 1000), type=pa.int64())",
                "pa.table({'id': <array of 100>})",
                "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
                f"hybrid.execute({JOIN_SQL!r}, [])",
                f"hybrid.extract_statements({JOIN_SQL!r})",
                f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
                "hybrid.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
                f"hybrid.execute({VECTORS_DDL!r}, [])",
                f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
                f"remote.execute({VECTORS_SQL!r}, [])",
                (
                    f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                    "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
                ),
                (
                    "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, "
                    f"0.466796875, -0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, "
                    "'cosine')"
                ),
                f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
                f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
                f"hybrid.execute({DROP_FACTS_SQL!r}, [])",
                f"hybrid.execute({DROP_VECTORS_SQL!r}, [])",
                f"hybrid.execute({DROP_DOCUMENTS_SQL!r}, [])",
                "returned <CapabilityReport: 9 results>",
            ],
            "report": {
                "provider": "motherduck",
                "server": {
                    "duckdb": "v2.0.1",
                    "motherduck_extension": "v2.0.1-example",
                },
                "capabilities": {
                    "relational-sql": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "transactions": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "columnar-analytics": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "json-documents": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "vector-storage": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "vector-similarity": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "document-store": {
                        "documented": "unsupported",
                        "probe": "skipped",
                    },
                    "hybrid-execution": {
                        "documented": "documented",
                        "probe": "verified",
                    },
                    "iceberg-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                    "ducklake-tables": {
                        "documented": "documented",
                        "probe": "skipped",
                    },
                },
                "probes": [
                    {
                        "capability": "relational-sql",
                        "probe": "server-catalogue",
                        "status": "verified",
                        "detail": "the MotherDuck catalogue lists the configured database",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-policy-guard",
                        "status": "verified",
                        "detail": "the local policy refused a MotherDuck attach before execution",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "remote-saas-isolation",
                        "status": "verified",
                        "detail": "SaaS mode refused a local file read (PermissionException)",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "json-documents",
                        "probe": "json-column",
                        "status": "verified",
                        "detail": (
                            "JSON documents stored in a MotherDuck table and queried by path"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "transactions",
                        "probe": "rollback-and-commit",
                        "status": "verified",
                        "detail": (
                            "a rollback left nothing; a two-row commit was visible to another "
                            "session"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "columnar-analytics",
                        "probe": "grouped-aggregate",
                        "status": "verified",
                        "detail": (
                            "grouped aggregate over 100,000 rows; remote operators: Hash Group "
                            "By, Seq Scan"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "hybrid-execution",
                        "probe": "local-remote-join",
                        "status": "verified",
                        "detail": (
                            "a local Arrow table joined a MotherDuck table (100 rows; plan: local "
                            "and remote)"
                        ),
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-storage",
                        "probe": "double-arrays",
                        "status": "verified",
                        "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                    {
                        "capability": "vector-similarity",
                        "probe": "array-cosine",
                        "status": "verified",
                        "detail": "array_cosine_similarity top-5 matches Python to 1e-9",
                        "error_kind": None,
                        "elapsed_ms": 1.2,
                    },
                ],
                "investigations": {
                    "client_lakehouse_extensions": {
                        "error": "the operation is not permitted under this policy",
                        "error_kind": "PermissionException",
                    },
                    "ducklake": (
                        "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not provisioned"
                    ),
                    "iceberg": (
                        "documented (iceberg_scan, REST catalogues); no R2 secret in MotherDuck"
                    ),
                },
            },
        },
        "version query fails": {
            "calls": [
                "remote.connect()",
                "remote.execute('SELECT version(), md_version()', [])",
                (
                    "raised AnalyticalError: query failed under the remote policy: network or I/O "
                    "failure (IOException)."
                ),
            ],
            "report": None,
        },
        "cleanup fails": {
            "calls": [
                "remote.connect()",
                "remote.execute('SELECT version(), md_version()', [])",
                f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
                f"remote.execute({SAAS_PROBE_SQL!r}, [])",
                "hybrid.connect()",
                f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
                (
                    f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": '
                    '[1, 2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": '
                    "[]}'])"
                ),
                f"remote.execute({JSON_PATHS_SQL!r}, [])",
                f"hybrid.execute({EVENTS_DDL!r}, [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
                "hybrid.execute('ROLLBACK', [])",
                "hybrid.execute('BEGIN TRANSACTION', [])",
                f"hybrid.execute({COMMITTED_SQL!r}, [])",
                "hybrid.execute('COMMIT', [])",
                f"remote.execute({EVENTS_SQL!r}, [])",
                f"remote.execute({FACTS_DDL!r}, [])",
                f"remote.execute({GROUPED_SQL!r}, [])",
                f"remote.extract_statements({GROUPED_SQL!r})",
                f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
                "import_module('pyarrow')",
                "pa.int64()",
                "pa.array(range(0, 100000, 1000), type=pa.int64())",
                "pa.table({'id': <array of 100>})",
                "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
                f"hybrid.execute({JOIN_SQL!r}, [])",
                f"hybrid.extract_statements({JOIN_SQL!r})",
                f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
                "hybrid.unregister('__dpl_local_ids')",
                "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
                f"hybrid.execute({VECTORS_DDL!r}, [])",
                f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
                f"remote.execute({VECTORS_SQL!r}, [])",
                (
                    f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                    "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
                ),
                (
                    "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, "
                    f"0.466796875, -0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, "
                    "'cosine')"
                ),
                f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
                f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
                (
                    "raised AnalyticalError: execute failed under the hybrid policy: a catalog "
                    "object is missing or already exists (CatalogException)."
                ),
            ],
            "report": None,
        },
        "engines: remote and remote": {
            "calls": [
                "raised ValueError: discover needs one remote and one hybrid engine.",
            ],
            "report": None,
        },
        "engines: hybrid and remote": {
            "calls": [
                "raised ValueError: discover needs one remote and one hybrid engine.",
            ],
            "report": None,
        },
        "engines: local and hybrid": {
            "calls": [
                "raised ValueError: discover needs one remote and one hybrid engine.",
            ],
            "report": None,
        },
        "engines: hybrid and hybrid": {
            "calls": [
                "raised ValueError: discover needs one remote and one hybrid engine.",
            ],
            "report": None,
        },
    },
    "reports": {
        "full report, documented profile": {
            "provider": "motherduck",
            "server": {
                "duckdb": "v2.0.1",
                "motherduck_extension": "v2.0.1-example",
            },
            "capabilities": {
                "relational-sql": {
                    "documented": "documented",
                    "probe": "verified",
                },
                "transactions": {
                    "documented": "documented",
                    "probe": "verified",
                },
                "columnar-analytics": {
                    "documented": "documented",
                    "probe": "verified",
                },
                "json-documents": {
                    "documented": "documented",
                    "probe": "verified",
                },
                "vector-storage": {
                    "documented": "documented",
                    "probe": "verified",
                },
                "vector-similarity": {
                    "documented": "documented",
                    "probe": "verified",
                },
                "document-store": {
                    "documented": "unsupported",
                    "probe": "skipped",
                },
                "hybrid-execution": {
                    "documented": "documented",
                    "probe": "verified",
                },
                "iceberg-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "ducklake-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
            },
            "probes": [
                {
                    "capability": "relational-sql",
                    "probe": "server-catalogue",
                    "status": "verified",
                    "detail": "the MotherDuck catalogue lists the configured database",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "local-policy-guard",
                    "status": "verified",
                    "detail": "the local policy refused a MotherDuck attach before execution",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "remote-saas-isolation",
                    "status": "verified",
                    "detail": "SaaS mode refused a local file read (PermissionException)",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "json-documents",
                    "probe": "json-column",
                    "status": "verified",
                    "detail": "JSON documents stored in a MotherDuck table and queried by path",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "transactions",
                    "probe": "rollback-and-commit",
                    "status": "verified",
                    "detail": (
                        "a rollback left nothing; a two-row commit was visible to another session"
                    ),
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "columnar-analytics",
                    "probe": "grouped-aggregate",
                    "status": "verified",
                    "detail": (
                        "grouped aggregate over 100,000 rows; remote operators: Hash Group By, "
                        "Seq Scan"
                    ),
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "local-remote-join",
                    "status": "verified",
                    "detail": (
                        "a local Arrow table joined a MotherDuck table (100 rows; plan: local and "
                        "remote)"
                    ),
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "vector-storage",
                    "probe": "double-arrays",
                    "status": "verified",
                    "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "vector-similarity",
                    "probe": "array-cosine",
                    "status": "verified",
                    "detail": "array_cosine_similarity top-5 matches Python to 1e-9",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
            ],
            "investigations": {
                "client_lakehouse_extensions": {
                    "ducklake": {
                        "installed": True,
                        "loaded": False,
                    },
                    "iceberg": {
                        "installed": False,
                        "loaded": False,
                    },
                },
                "ducklake": "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not provisioned",
                "iceberg": (
                    "documented (iceberg_scan, REST catalogues); no R2 secret in MotherDuck"
                ),
            },
        },
        "full report, deployment's evidence": {
            "provider": "motherduck",
            "server": {
                "duckdb": "v2.0.1",
                "motherduck_extension": "v2.0.1-example",
            },
            "capabilities": {
                "relational-sql": {
                    "documented": "verified",
                    "probe": "verified",
                },
                "transactions": {
                    "documented": "verified",
                    "probe": "verified",
                },
                "columnar-analytics": {
                    "documented": "verified",
                    "probe": "verified",
                },
                "json-documents": {
                    "documented": "verified",
                    "probe": "verified",
                },
                "vector-storage": {
                    "documented": "verified",
                    "probe": "verified",
                },
                "vector-similarity": {
                    "documented": "verified",
                    "probe": "verified",
                },
                "document-store": {
                    "documented": "unsupported",
                    "probe": "skipped",
                },
                "hybrid-execution": {
                    "documented": "verified",
                    "probe": "verified",
                },
                "iceberg-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "ducklake-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
            },
            "probes": [
                {
                    "capability": "relational-sql",
                    "probe": "server-catalogue",
                    "status": "verified",
                    "detail": "the MotherDuck catalogue lists the configured database",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "local-policy-guard",
                    "status": "verified",
                    "detail": "the local policy refused a MotherDuck attach before execution",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "remote-saas-isolation",
                    "status": "verified",
                    "detail": "SaaS mode refused a local file read (PermissionException)",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "json-documents",
                    "probe": "json-column",
                    "status": "verified",
                    "detail": "JSON documents stored in a MotherDuck table and queried by path",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "transactions",
                    "probe": "rollback-and-commit",
                    "status": "verified",
                    "detail": (
                        "a rollback left nothing; a two-row commit was visible to another session"
                    ),
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "columnar-analytics",
                    "probe": "grouped-aggregate",
                    "status": "verified",
                    "detail": (
                        "grouped aggregate over 100,000 rows; remote operators: Hash Group By, "
                        "Seq Scan"
                    ),
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "local-remote-join",
                    "status": "verified",
                    "detail": (
                        "a local Arrow table joined a MotherDuck table (100 rows; plan: local and "
                        "remote)"
                    ),
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "vector-storage",
                    "probe": "double-arrays",
                    "status": "verified",
                    "detail": "64 synthetic DOUBLE[8] vectors round-tripped exactly",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
                {
                    "capability": "vector-similarity",
                    "probe": "array-cosine",
                    "status": "verified",
                    "detail": "array_cosine_similarity top-5 matches Python to 1e-9",
                    "error_kind": None,
                    "elapsed_ms": 1.2,
                },
            ],
            "investigations": {
                "client_lakehouse_extensions": {
                    "ducklake": {
                        "installed": True,
                        "loaded": False,
                    },
                    "iceberg": {
                        "installed": False,
                        "loaded": False,
                    },
                },
                "ducklake": "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not provisioned",
                "iceberg": (
                    "documented (iceberg_scan, REST catalogues); no R2 secret in MotherDuck"
                ),
            },
        },
        "full report, nothing registered": (
            "raised KeyError: \"Unknown provider 'motherduck'; known: .\""
        ),
        "full report, another provider only": (
            "raised KeyError: \"Unknown provider 'motherduck'; known: example-other.\""
        ),
        "constructed report, outcomes": {
            "object-storage": "skipped",
            "relational-sql": "verified",
            "transactions": "skipped",
            "distributed-transactions": "skipped",
            "columnar-analytics": "skipped",
            "json-documents": "skipped",
            "vector-storage": "skipped",
            "vector-similarity": "skipped",
            "vector-index": "verified",
            "full-text-search": "skipped",
            "document-store": "skipped",
            "change-streams": "failed",
            "hybrid-execution": "failed",
            "iceberg-tables": "skipped",
            "ducklake-tables": "skipped",
            "event-broker": "skipped",
        },
        "constructed report, results": [
            (
                "ProbeResult(capability=<Capability.RELATIONAL_SQL: 'relational-sql'>, "
                "probe='server-catalogue', status='verified', detail='listed', error_kind=None, "
                "elapsed_ms=0.0)"
            ),
            (
                "ProbeResult(capability=<Capability.HYBRID_EXECUTION: 'hybrid-execution'>, "
                "probe='local-policy-guard', status='verified', detail='ok', error_kind=None, "
                "elapsed_ms=0.05)"
            ),
            (
                "ProbeResult(capability=<Capability.HYBRID_EXECUTION: 'hybrid-execution'>, "
                "probe='remote-saas-isolation', status='failed', detail='refused with "
                "IOException', error_kind=None, elapsed_ms=12.3456)"
            ),
            (
                "ProbeResult(capability=<Capability.VECTOR_INDEX: 'vector-index'>, "
                "probe='example-index', status='verified', detail='ok', error_kind=None, "
                "elapsed_ms=2.25)"
            ),
            (
                "ProbeResult(capability=<Capability.DOCUMENT_STORE: 'document-store'>, "
                "probe='example-store', status='skipped', detail='not run', error_kind=None, "
                "elapsed_ms=0.0)"
            ),
            (
                "ProbeResult(capability=<Capability.CHANGE_STREAMS: 'change-streams'>, "
                "probe='example-stream', status='failed', detail='x', error_kind='IOException', "
                "elapsed_ms=0.0)"
            ),
        ],
        "constructed report, documented profile": {
            "provider": "motherduck",
            "server": {
                "duckdb": "v2.0.1",
                "motherduck_extension": "v2.0.1-example",
            },
            "capabilities": {
                "relational-sql": {
                    "documented": "documented",
                    "probe": "verified",
                },
                "transactions": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "columnar-analytics": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "json-documents": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "vector-storage": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "vector-similarity": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "vector-index": {
                    "documented": "unknown",
                    "probe": "verified",
                },
                "document-store": {
                    "documented": "unsupported",
                    "probe": "skipped",
                },
                "change-streams": {
                    "documented": "unknown",
                    "probe": "failed",
                },
                "hybrid-execution": {
                    "documented": "documented",
                    "probe": "failed",
                },
                "iceberg-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "ducklake-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
            },
            "probes": [
                {
                    "capability": "relational-sql",
                    "probe": "server-catalogue",
                    "status": "verified",
                    "detail": "listed",
                    "error_kind": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "local-policy-guard",
                    "status": "verified",
                    "detail": "ok",
                    "error_kind": None,
                    "elapsed_ms": 0.1,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "remote-saas-isolation",
                    "status": "failed",
                    "detail": "refused with IOException",
                    "error_kind": None,
                    "elapsed_ms": 12.3,
                },
                {
                    "capability": "vector-index",
                    "probe": "example-index",
                    "status": "verified",
                    "detail": "ok",
                    "error_kind": None,
                    "elapsed_ms": 2.2,
                },
                {
                    "capability": "document-store",
                    "probe": "example-store",
                    "status": "skipped",
                    "detail": "not run",
                    "error_kind": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "change-streams",
                    "probe": "example-stream",
                    "status": "failed",
                    "detail": "x",
                    "error_kind": "IOException",
                    "elapsed_ms": 0.0,
                },
            ],
            "investigations": {
                "client_lakehouse_extensions": {
                    "error": "x",
                    "error_kind": "PermissionException",
                },
            },
        },
        "constructed report, deployment's evidence": {
            "provider": "motherduck",
            "server": {
                "duckdb": "v2.0.1",
                "motherduck_extension": "v2.0.1-example",
            },
            "capabilities": {
                "relational-sql": {
                    "documented": "verified",
                    "probe": "verified",
                },
                "transactions": {
                    "documented": "verified",
                    "probe": "skipped",
                },
                "columnar-analytics": {
                    "documented": "verified",
                    "probe": "skipped",
                },
                "json-documents": {
                    "documented": "verified",
                    "probe": "skipped",
                },
                "vector-storage": {
                    "documented": "verified",
                    "probe": "skipped",
                },
                "vector-similarity": {
                    "documented": "verified",
                    "probe": "skipped",
                },
                "vector-index": {
                    "documented": "unknown",
                    "probe": "verified",
                },
                "document-store": {
                    "documented": "unsupported",
                    "probe": "skipped",
                },
                "change-streams": {
                    "documented": "unknown",
                    "probe": "failed",
                },
                "hybrid-execution": {
                    "documented": "verified",
                    "probe": "failed",
                },
                "iceberg-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "ducklake-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
            },
            "probes": [
                {
                    "capability": "relational-sql",
                    "probe": "server-catalogue",
                    "status": "verified",
                    "detail": "listed",
                    "error_kind": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "local-policy-guard",
                    "status": "verified",
                    "detail": "ok",
                    "error_kind": None,
                    "elapsed_ms": 0.1,
                },
                {
                    "capability": "hybrid-execution",
                    "probe": "remote-saas-isolation",
                    "status": "failed",
                    "detail": "refused with IOException",
                    "error_kind": None,
                    "elapsed_ms": 12.3,
                },
                {
                    "capability": "vector-index",
                    "probe": "example-index",
                    "status": "verified",
                    "detail": "ok",
                    "error_kind": None,
                    "elapsed_ms": 2.2,
                },
                {
                    "capability": "document-store",
                    "probe": "example-store",
                    "status": "skipped",
                    "detail": "not run",
                    "error_kind": None,
                    "elapsed_ms": 0.0,
                },
                {
                    "capability": "change-streams",
                    "probe": "example-stream",
                    "status": "failed",
                    "detail": "x",
                    "error_kind": "IOException",
                    "elapsed_ms": 0.0,
                },
            ],
            "investigations": {
                "client_lakehouse_extensions": {
                    "error": "x",
                    "error_kind": "PermissionException",
                },
            },
        },
        "constructed report, nothing registered": (
            "raised KeyError: \"Unknown provider 'motherduck'; known: .\""
        ),
        "constructed report, another provider only": (
            "raised KeyError: \"Unknown provider 'motherduck'; known: example-other.\""
        ),
        "empty report, documented profile": {
            "provider": "motherduck",
            "server": {},
            "capabilities": {
                "relational-sql": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "transactions": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "columnar-analytics": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "json-documents": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "vector-storage": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "vector-similarity": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "document-store": {
                    "documented": "unsupported",
                    "probe": "skipped",
                },
                "hybrid-execution": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "iceberg-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
                "ducklake-tables": {
                    "documented": "documented",
                    "probe": "skipped",
                },
            },
            "probes": [],
            "investigations": {},
        },
    },
    "vectors": {
        "vector probes": [
            "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
            "hybrid.connect()",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
            "remote.connect()",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
            ),
            (
                "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, 0.466796875, "
                f"-0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, 'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '64 synthetic DOUBLE[8] vectors round-tripped exactly', "
                "'error_kind': None, 'elapsed_ms': 1.2}, {'capability': 'vector-similarity', "
                "'probe': 'array-cosine', 'status': 'verified', 'detail': "
                "'array_cosine_similarity top-5 matches Python to 1e-9', 'error_kind': None, "
                "'elapsed_ms': 1.2}]"
            ),
        ],
        "discover": [
            "remote.connect()",
            "remote.execute('SELECT version(), md_version()', [])",
            f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
            f"remote.execute({SAAS_PROBE_SQL!r}, [])",
            "hybrid.connect()",
            f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
            (
                f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": [1, '
                '2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": []}\'])'
            ),
            f"remote.execute({JSON_PATHS_SQL!r}, [])",
            f"hybrid.execute({EVENTS_DDL!r}, [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
            "hybrid.execute('ROLLBACK', [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({COMMITTED_SQL!r}, [])",
            "hybrid.execute('COMMIT', [])",
            f"remote.execute({EVENTS_SQL!r}, [])",
            f"remote.execute({FACTS_DDL!r}, [])",
            f"remote.execute({GROUPED_SQL!r}, [])",
            f"remote.extract_statements({GROUPED_SQL!r})",
            f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
            "import_module('pyarrow')",
            "pa.int64()",
            "pa.array(range(0, 100000, 1000), type=pa.int64())",
            "pa.table({'id': <array of 100>})",
            "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
            f"hybrid.execute({JOIN_SQL!r}, [])",
            f"hybrid.extract_statements({JOIN_SQL!r})",
            f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
            "hybrid.unregister('__dpl_local_ids')",
            "vector.synthetic_vectors(64, 8, seed='dpl-motherduck')",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {LAB_VECTOR_PARAMETERS})",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                f"remote.execute({SIMILARITY_SQL!r}, [[0.958984375, -0.0078125, 0.4453125, "
                "0.275390625, 0.466796875, -0.8251953125, 0.44921875, -0.029296875]])"
            ),
            (
                "vector.nearest([0.958984375, -0.0078125, 0.4453125, 0.275390625, 0.466796875, "
                f"-0.8251953125, 0.44921875, -0.029296875], {LAB_VECTORS}, 5, 'cosine')"
            ),
            f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
            f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
            f"hybrid.execute({DROP_FACTS_SQL!r}, [])",
            f"hybrid.execute({DROP_VECTORS_SQL!r}, [])",
            f"hybrid.execute({DROP_DOCUMENTS_SQL!r}, [])",
            "returned <CapabilityReport: 9 results>",
        ],
    },
    "quota": {
        "every figure": {
            "calls": [
                "datetime.now(datetime.timezone.utc)",
                "remote.connect()",
                f"remote.extract_statements({STORAGE_SQL!r})",
                f"remote.execute({STORAGE_SQL!r}, [])",
                f"remote.extract_statements({COMPUTE_SQL!r})",
                f"remote.execute({COMPUTE_SQL!r}, [])",
                f"remote.extract_statements({ACTIVITY_SQL!r})",
                f"remote.execute({ACTIVITY_SQL!r}, [])",
            ],
            "measure": {
                "measurements": [
                    (
                        "Measurement(provider_id='motherduck', metric='storage', value=7340032.0, "
                        "unit='bytes', method='storage_info over 2 owned database(s)', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                        "'lower-bound'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='compute', value=1.25, "
                        "unit='cu-hours', method='compute_usage uptime x size multiplier, 4 "
                        "session(s) this month', measured_at='2026-12-07T12:00:00+00:00', "
                        "basis=<Basis.ESTIMATED: 'estimated'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='users', value=None, "
                        "unit='users', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='service-accounts', "
                        "value=None, unit='accounts', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                ],
                "observations": {
                    "duckling_sizes_this_month": [
                        "Pulse",
                        "Standard",
                    ],
                },
            },
            "activity": {
                "status": "observed",
                "queries": 12,
                "execution_seconds": 3.142,
                "bytes_uploaded": 4096,
                "bytes_downloaded": 1024,
                "basis": "query_history: wall-clock time and client transfer, not metered compute",
            },
        },
        "Lite plan": {
            "calls": [
                "datetime.now(datetime.timezone.utc)",
                "remote.connect()",
                f"remote.extract_statements({STORAGE_SQL!r})",
                f"remote.execute({STORAGE_SQL!r}, [])",
                f"remote.extract_statements({COMPUTE_SQL!r})",
                f"remote.execute({COMPUTE_SQL!r}, [])",
                f"remote.extract_statements({ACTIVITY_SQL!r})",
                f"remote.execute({ACTIVITY_SQL!r}, [])",
            ],
            "measure": {
                "measurements": [
                    (
                        "Measurement(provider_id='motherduck', metric='storage', value=12288.0, "
                        "unit='bytes', method='storage_info over 1 owned database(s)', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                        "'lower-bound'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='compute', value=None, "
                        "unit='cu-hours', method='not available on this MotherDuck plan', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='users', value=None, "
                        "unit='users', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='service-accounts', "
                        "value=None, unit='accounts', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                ],
                "observations": {},
            },
            "activity": {
                "status": "unknown",
                "error": "not available on this MotherDuck plan",
                "error_kind": "Error",
            },
        },
        "storage refused": {
            "calls": [
                "datetime.now(datetime.timezone.utc)",
                "remote.connect()",
                f"remote.extract_statements({STORAGE_SQL!r})",
                f"remote.execute({STORAGE_SQL!r}, [])",
                f"remote.extract_statements({COMPUTE_SQL!r})",
                f"remote.execute({COMPUTE_SQL!r}, [])",
                f"remote.extract_statements({ACTIVITY_SQL!r})",
                f"remote.execute({ACTIVITY_SQL!r}, [])",
            ],
            "measure": {
                "measurements": [
                    (
                        "Measurement(provider_id='motherduck', metric='storage', value=None, "
                        "unit='bytes', method='a catalog object is missing or already exists', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='compute', value=0.5, "
                        "unit='cu-hours', method='compute_usage uptime x size multiplier, 1 "
                        "session(s) this month', measured_at='2026-12-07T12:00:00+00:00', "
                        "basis=<Basis.ESTIMATED: 'estimated'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='users', value=None, "
                        "unit='users', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='service-accounts', "
                        "value=None, unit='accounts', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                ],
                "observations": {
                    "duckling_sizes_this_month": [
                        "Pulse",
                    ],
                },
            },
            "activity": {
                "status": "unknown",
                "error": "the operation is not permitted under this policy",
                "error_kind": "PermissionException",
            },
        },
        "nothing readable": {
            "calls": [
                "datetime.now(datetime.timezone.utc)",
                "remote.connect()",
                f"remote.extract_statements({STORAGE_SQL!r})",
                f"remote.execute({STORAGE_SQL!r}, [])",
                f"remote.extract_statements({COMPUTE_SQL!r})",
                f"remote.execute({COMPUTE_SQL!r}, [])",
                f"remote.extract_statements({ACTIVITY_SQL!r})",
                f"remote.execute({ACTIVITY_SQL!r}, [])",
            ],
            "measure": {
                "measurements": [
                    (
                        "Measurement(provider_id='motherduck', metric='storage', value=None, "
                        "unit='bytes', method='network or I/O failure', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='compute', value=None, "
                        "unit='cu-hours', method='network or I/O failure', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='users', value=None, "
                        "unit='users', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='service-accounts', "
                        "value=None, unit='accounts', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                ],
                "observations": {},
            },
            "activity": {
                "status": "unknown",
                "error": "network or I/O failure",
                "error_kind": "IOException",
            },
        },
        "no sessions this month": {
            "calls": [
                "datetime.now(datetime.timezone.utc)",
                "remote.connect()",
                f"remote.extract_statements({STORAGE_SQL!r})",
                f"remote.execute({STORAGE_SQL!r}, [])",
                f"remote.extract_statements({COMPUTE_SQL!r})",
                f"remote.execute({COMPUTE_SQL!r}, [])",
                f"remote.extract_statements({ACTIVITY_SQL!r})",
                f"remote.execute({ACTIVITY_SQL!r}, [])",
            ],
            "measure": {
                "measurements": [
                    (
                        "Measurement(provider_id='motherduck', metric='storage', value=0.0, "
                        "unit='bytes', method='storage_info over 0 owned database(s)', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.LOWER_BOUND: "
                        "'lower-bound'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='compute', value=0.0, "
                        "unit='cu-hours', method='compute_usage uptime x size multiplier, 0 "
                        "session(s) this month', measured_at='2026-12-07T12:00:00+00:00', "
                        "basis=<Basis.ESTIMATED: 'estimated'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='users', value=None, "
                        "unit='users', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='service-accounts', "
                        "value=None, unit='accounts', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                ],
                "observations": {
                    "duckling_sizes_this_month": [],
                },
            },
            "activity": {
                "status": "observed",
                "queries": 0,
                "execution_seconds": 0.0,
                "bytes_uploaded": 0,
                "bytes_downloaded": 0,
                "basis": "query_history: wall-clock time and client transfer, not metered compute",
            },
        },
        "float figures": {
            "calls": [
                "datetime.now(datetime.timezone.utc)",
                "remote.connect()",
                f"remote.extract_statements({STORAGE_SQL!r})",
                f"remote.execute({STORAGE_SQL!r}, [])",
                f"remote.extract_statements({COMPUTE_SQL!r})",
                f"remote.execute({COMPUTE_SQL!r}, [])",
                f"remote.extract_statements({ACTIVITY_SQL!r})",
                f"remote.execute({ACTIVITY_SQL!r}, [])",
            ],
            "measure": {
                "measurements": [
                    (
                        "Measurement(provider_id='motherduck', metric='storage', "
                        "value=15000000000.0, unit='bytes', method='storage_info over 3 owned "
                        "database(s)', measured_at='2026-12-07T12:00:00+00:00', "
                        "basis=<Basis.LOWER_BOUND: 'lower-bound'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='compute', value=10.000001, "
                        "unit='cu-hours', method='compute_usage uptime x size multiplier, 1 "
                        "session(s) this month', measured_at='2026-12-07T12:00:00+00:00', "
                        "basis=<Basis.ESTIMATED: 'estimated'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='users', value=None, "
                        "unit='users', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                    (
                        "Measurement(provider_id='motherduck', metric='service-accounts', "
                        "value=None, unit='accounts', method='not exposed over SQL', "
                        "measured_at='2026-12-07T12:00:00+00:00', basis=<Basis.MEASURED: "
                        "'measured'>)"
                    ),
                ],
                "observations": {
                    "duckling_sizes_this_month": [
                        "1",
                        "Jumbo",
                    ],
                },
            },
            "activity": {
                "status": "observed",
                "queries": 1,
                "execution_seconds": 0.001,
                "bytes_uploaded": 0,
                "bytes_downloaded": 1,
                "basis": "query_history: wall-clock time and client transfer, not metered compute",
            },
        },
    },
    "module": {
        "capabilities": [
            ("('dpl_probe_events', 'dpl_probe_facts', 'dpl_probe_vectors', 'dpl_probe_documents')"),
            ("('dpl_probe_events', 'dpl_probe_facts', 'dpl_probe_vectors', 'dpl_probe_documents')"),
            "(8, 64, 100000)",
            "'motherduck'",
            "('verified', 'failed', 'skipped')",
            "['ProbeMismatch', 'RuntimeError', 'Exception', 'BaseException', 'object']",
        ],
        "quota": [
            STORAGE_SQL,
            ACTIVITY_SQL,
            COMPUTE_SQL,
            "motherduck",
        ],
    },
}

# Frozen from this package, not the lab: SCENARIOS['vectors'] with the default VECTOR_SEED.
DEFAULT_SEED_FROZEN: dict[str, dict[str, Any]] = {
    "vectors": {
        "vector probes": [
            "vector.synthetic_vectors(64, 8, seed='dpl-probe')",
            "hybrid.connect()",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {DEFAULT_VECTOR_PARAMETERS})",
            "remote.connect()",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                f"remote.execute({SIMILARITY_SQL!r}, [[0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8466796875, -0.88671875, 0.19140625, -0.1787109375]])"
            ),
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                f"-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], {DEFAULT_VECTORS}, 5, "
                "'cosine')"
            ),
            (
                "returned [{'capability': 'vector-storage', 'probe': 'double-arrays', 'status': "
                "'verified', 'detail': '64 synthetic DOUBLE[8] vectors round-tripped exactly', "
                "'error_kind': None, 'elapsed_ms': 1.2}, {'capability': 'vector-similarity', "
                "'probe': 'array-cosine', 'status': 'verified', 'detail': "
                "'array_cosine_similarity top-5 matches Python to 1e-9', 'error_kind': None, "
                "'elapsed_ms': 1.2}]"
            ),
        ],
        "discover": [
            "remote.connect()",
            "remote.execute('SELECT version(), md_version()', [])",
            f"remote.execute({CATALOGUE_SQL!r}, ['example_db'])",
            f"remote.execute({SAAS_PROBE_SQL!r}, [])",
            "hybrid.connect()",
            f"hybrid.execute({DOCUMENTS_DDL!r}, [])",
            (
                f'hybrid.execute({DOCUMENTS_INSERT_SQL!r}, [\'{{"kind": "gdp", "tags": [1, '
                '2, 3], "nested": {"value": 7.5}}\', \'{"kind": "cpi", "tags": []}\'])'
            ),
            f"remote.execute({JSON_PATHS_SQL!r}, [])",
            f"hybrid.execute({EVENTS_DDL!r}, [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({ROLLED_BACK_SQL!r}, [])",
            "hybrid.execute('ROLLBACK', [])",
            "hybrid.execute('BEGIN TRANSACTION', [])",
            f"hybrid.execute({COMMITTED_SQL!r}, [])",
            "hybrid.execute('COMMIT', [])",
            f"remote.execute({EVENTS_SQL!r}, [])",
            f"remote.execute({FACTS_DDL!r}, [])",
            f"remote.execute({GROUPED_SQL!r}, [])",
            f"remote.extract_statements({GROUPED_SQL!r})",
            f"remote.execute({GROUPED_EXPLAIN_SQL!r}, [])",
            "import_module('pyarrow')",
            "pa.int64()",
            "pa.array(range(0, 100000, 1000), type=pa.int64())",
            "pa.table({'id': <array of 100>})",
            "hybrid.register('__dpl_local_ids', <arrow table of 100 rows>)",
            f"hybrid.execute({JOIN_SQL!r}, [])",
            f"hybrid.extract_statements({JOIN_SQL!r})",
            f"hybrid.execute({JOIN_EXPLAIN_SQL!r}, [])",
            "hybrid.unregister('__dpl_local_ids')",
            "vector.synthetic_vectors(64, 8, seed='dpl-probe')",
            f"hybrid.execute({VECTORS_DDL!r}, [])",
            f"hybrid.execute({VECTORS_INSERT_SQL!r}, {DEFAULT_VECTOR_PARAMETERS})",
            f"remote.execute({VECTORS_SQL!r}, [])",
            (
                f"remote.execute({SIMILARITY_SQL!r}, [[0.962890625, -0.033203125, -0.81640625, "
                "-0.349609375, -0.8466796875, -0.88671875, 0.19140625, -0.1787109375]])"
            ),
            (
                "vector.nearest([0.962890625, -0.033203125, -0.81640625, -0.349609375, "
                f"-0.8466796875, -0.88671875, 0.19140625, -0.1787109375], {DEFAULT_VECTORS}, 5, "
                "'cosine')"
            ),
            f"hybrid.execute({EXTENSIONS_SQL!r}, [])",
            f"hybrid.execute({DROP_EVENTS_SQL!r}, [])",
            f"hybrid.execute({DROP_FACTS_SQL!r}, [])",
            f"hybrid.execute({DROP_VECTORS_SQL!r}, [])",
            f"hybrid.execute({DROP_DOCUMENTS_SQL!r}, [])",
            "returned <CapabilityReport: 9 results>",
        ],
    },
}


SCENARIO_MODULES = SimpleNamespace(
    engine=analytical_engine,
    capabilities=connectors_capabilities,
    quota=connectors_quota,
    settings=motherduck_settings,
    model=core_providers,
)
"""This package's modules, in the roles the scenarios give the lab's."""
LAB_CASES = [(scenario, case) for scenario, cases in LAB_FROZEN.items() for case in cases]
DEFAULT_SEED_CASES = [
    (scenario, case) for scenario, cases in DEFAULT_SEED_FROZEN.items() for case in cases
]
SEEDED = (
    "vector.synthetic_vectors(",
    "vector.nearest(",
    f"hybrid.execute({VECTORS_INSERT_SQL!r}, ",
    f"remote.execute({SIMILARITY_SQL!r}, ",
)
"""The log lines that carry the synthetic vectors, and so the seed."""


@contextmanager
def _vector_seed(seed: str) -> Iterator[None]:
    """``capabilities.VECTOR_SEED`` set, as a deployment's root sets it; restored afterwards."""
    saved = connectors_capabilities.VECTOR_SEED
    connectors_capabilities.VECTOR_SEED = seed
    try:
        yield
    finally:
        connectors_capabilities.VECTOR_SEED = saved


@pytest.fixture(scope="module")
def reports() -> dict[str, dict[str, dict[str, Any]]]:
    """Every scenario run once on this package's modules, with the lab's seed, and the vector
    scenario with the default seed; the registry and the seed are restored afterwards.

    ``register`` empties the registry and installs the given providers with
    ``install_providers``, as a deployment does.
    """
    saved = provider_registry.REGISTRATIONS, provider_registry._registered

    def register(providers: Any) -> None:
        provider_registry.REGISTRATIONS = ExtensionPoint("test providers")
        provider_registry._registered = {}
        provider_registry.install_providers(providers)

    try:
        with _vector_seed(LAB_SEED):
            lab = {name: run(SCENARIO_MODULES, register) for name, run in SCENARIOS.items()}
        default = {
            name: SCENARIOS[name](SCENARIO_MODULES, register) for name in DEFAULT_SEED_FROZEN
        }
    finally:
        provider_registry.REGISTRATIONS, provider_registry._registered = saved
    return {"lab": lab, "default": default}


@pytest.mark.parametrize(("scenario", "case"), LAB_CASES)
def test_lab_calls_and_outcomes_are_frozen(
    reports: dict[str, dict[str, dict[str, Any]]], scenario: str, case: str
) -> None:
    assert reports["lab"][scenario][case] == LAB_FROZEN[scenario][case]


@pytest.mark.parametrize(("scenario", "case"), DEFAULT_SEED_CASES)
def test_default_seed_calls_are_frozen(
    reports: dict[str, dict[str, dict[str, Any]]], scenario: str, case: str
) -> None:
    assert reports["default"][scenario][case] == DEFAULT_SEED_FROZEN[scenario][case]


def test_every_case_is_frozen_in_order(reports: dict[str, dict[str, dict[str, Any]]]) -> None:
    assert list(SCENARIOS) == list(LAB_FROZEN)
    for frozen, observed in (
        (LAB_FROZEN, reports["lab"]),
        (DEFAULT_SEED_FROZEN, reports["default"]),
    ):
        assert {name: list(cases) for name, cases in observed.items()} == {
            name: list(cases) for name, cases in frozen.items()
        }


def test_the_seed_is_a_neutral_module_global_and_changes_only_the_vectors() -> None:
    """The default seed names no deployment; with it, only the vector-carrying lines differ."""
    assert connectors_capabilities.VECTOR_SEED == "dpl-probe"
    lab_text, default_text = repr(LAB_FROZEN), repr(DEFAULT_SEED_FROZEN)
    assert lab_text.count(f"seed={LAB_SEED!r}") > 10 and "dpl-probe" not in lab_text
    assert default_text.count("seed='dpl-probe'") == 2 and LAB_SEED not in default_text
    for case, lab_log in LAB_FROZEN["vectors"].items():
        default_log = DEFAULT_SEED_FROZEN["vectors"][case]
        assert len(lab_log) == len(default_log)
        changed = [line for line, other in zip(lab_log, default_log, strict=True) if line != other]
        assert changed and all(line.startswith(SEEDED) for line in changed), changed


def test_the_scenario_provider_is_the_documented_profile() -> None:
    """The reports above were described over the documented MotherDuck profile itself."""
    assert motherduck_provider(core_providers) == documented.MOTHERDUCK


def test_probe_cleanup_and_quota_queries_are_frozen() -> None:
    """Every probe table is dropped, in this order; the quota queries are the module's own."""
    tables = connectors_capabilities.PROBE_TABLES
    drops = [f'DROP TABLE IF EXISTS "{DATABASE}"."{SCHEMA}"."{name}"' for name in tables]
    assert drops == [DROP_EVENTS_SQL, DROP_FACTS_SQL, DROP_VECTORS_SQL, DROP_DOCUMENTS_SQL]
    assert LAB_FROZEN["probes"]["cleanup"] == [
        "hybrid.connect()",
        *(f"hybrid.execute({sql!r}, [])" for sql in drops),
        f"returned {list(tables)!r}",
    ]
    quota = connectors_quota
    assert (quota.STORAGE_SQL, quota.COMPUTE_SQL, quota.ACTIVITY_SQL) == (
        STORAGE_SQL,
        COMPUTE_SQL,
        ACTIVITY_SQL,
    )


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
