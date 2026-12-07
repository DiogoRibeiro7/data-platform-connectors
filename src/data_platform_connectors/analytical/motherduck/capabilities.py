"""Capability discovery for MotherDuck: documented claims kept apart from verified probes.

Probes run in the configured database and schema, write only tables named ``dpl_probe_*``
and drop them when the run ends. Vectors are synthetic; no embedding service is called.
The policy probes check that the local policy refuses MotherDuck references before
execution and that SaaS mode refuses local file access.

The lakehouse checks are investigations only. They report whether the ``iceberg`` and
``ducklake`` extensions are available to this client. They create no DuckLake database or
catalogue and read no Iceberg table, because either would need a new catalogue or R2
credentials inside MotherDuck.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from importlib import import_module
from typing import Literal

from data_platform_core.config.providers import Capability

from data_platform_connectors import vector
from data_platform_connectors.analytical.engine import (
    AnalyticalEngine,
    AnalyticalError,
    Policy,
    quote,
)
from data_platform_connectors.analytical.motherduck.settings import PROVIDER_ID, MotherDuckSettings
from data_platform_connectors.providers.registry import provider

Status = Literal["verified", "failed", "skipped"]

EVENTS = "dpl_probe_events"
FACTS = "dpl_probe_facts"
VECTORS = "dpl_probe_vectors"
DOCUMENTS = "dpl_probe_documents"
PROBE_TABLES = (EVENTS, FACTS, VECTORS, DOCUMENTS)
DIMENSIONS = 8
VECTOR_COUNT = 64
FACT_ROWS = 100_000
VECTOR_SEED = "dpl-probe"
"""The seed of the synthetic probe vectors, read on every run; a deployment may set its own."""


@dataclass(frozen=True, slots=True)
class ProbeResult:
    capability: Capability
    probe: str
    status: Status
    detail: str
    error_kind: str | None = None
    elapsed_ms: float = 0.0

    def describe(self) -> dict[str, object]:
        return {
            "capability": self.capability.value,
            "probe": self.probe,
            "status": self.status,
            "detail": self.detail,
            "error_kind": self.error_kind,
            "elapsed_ms": round(self.elapsed_ms, 1),
        }


class ProbeMismatch(RuntimeError):
    """A probe ran but MotherDuck returned something other than expected."""


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise ProbeMismatch(message)


def _run(capability: Capability, probe: str, body: Callable[[], str]) -> ProbeResult:
    started = time.perf_counter()

    def elapsed() -> float:
        return (time.perf_counter() - started) * 1000

    try:
        detail = body()
    except AnalyticalError as error:
        return ProbeResult(capability, probe, "failed", error.category, error.kind, elapsed())
    except ProbeMismatch as error:
        return ProbeResult(capability, probe, "failed", str(error), None, elapsed())
    return ProbeResult(capability, probe, "verified", detail, None, elapsed())


class Probes:
    """Probe bodies bound to one remote session, one hybrid session and the target schema."""

    def __init__(
        self, settings: MotherDuckSettings, remote: AnalyticalEngine, hybrid: AnalyticalEngine
    ) -> None:
        self.settings = settings
        self.remote = remote
        self.hybrid = hybrid

    def table(self, name: str) -> str:
        return f"{quote(self.settings.database)}.{quote(self.settings.schema)}.{quote(name)}"

    def relational(self) -> ProbeResult:
        def body() -> str:
            # Constant expressions may be evaluated by the client; the server catalogue is not.
            listed = self.remote.scalar(
                "SELECT count(*) FROM md_information_schema.databases WHERE name = ?",
                (self.settings.database,),
            )
            _expect(listed == 1, "MotherDuck does not list the configured database")
            return "the MotherDuck catalogue lists the configured database"

        return _run(Capability.RELATIONAL_SQL, "server-catalogue", body)

    def transactions(self) -> ProbeResult:
        def body() -> str:
            events = self.table(EVENTS)
            self.hybrid.execute(f"CREATE OR REPLACE TABLE {events} (id INTEGER, step INTEGER)")
            self.hybrid.execute("BEGIN TRANSACTION")
            self.hybrid.execute(f"INSERT INTO {events} VALUES (1, 1)")
            self.hybrid.execute("ROLLBACK")
            self.hybrid.execute("BEGIN TRANSACTION")
            self.hybrid.execute(f"INSERT INTO {events} VALUES (2, 1), (3, 2)")
            self.hybrid.execute("COMMIT")
            ids = [row[0] for row in self.remote.query(f"SELECT id FROM {events} ORDER BY id").rows]
            _expect(ids == [2, 3], "committed and rolled-back writes differ from expectation")
            return "a rollback left nothing; a two-row commit was visible to another session"

        return _run(Capability.TRANSACTIONS, "rollback-and-commit", body)

    def json_documents(self) -> ProbeResult:
        def body() -> str:
            documents = self.table(DOCUMENTS)
            self.hybrid.execute(f"CREATE OR REPLACE TABLE {documents} (id INTEGER, doc JSON)")
            self.hybrid.execute(
                f"INSERT INTO {documents} VALUES (1, ?), (2, ?)",
                (
                    '{"kind": "gdp", "tags": [1, 2, 3], "nested": {"value": 7.5}}',
                    '{"kind": "cpi", "tags": []}',
                ),
            )
            rows = self.remote.query(
                "SELECT id, json_extract_string(doc, '$.kind'), "
                "CAST(json_extract(doc, '$.nested.value') AS DOUBLE), "
                f"json_array_length(doc, '$.tags') FROM {documents} ORDER BY id"
            ).rows
            expected = [(1, "gdp", 7.5, 3), (2, "cpi", None, 0)]
            _expect([tuple(row) for row in rows] == expected, "JSON paths returned other values")
            return "JSON documents stored in a MotherDuck table and queried by path"

        return _run(Capability.JSON_DOCUMENTS, "json-column", body)

    def columnar(self) -> ProbeResult:
        def body() -> str:
            facts = self.table(FACTS)
            self.remote.execute(
                f"CREATE OR REPLACE TABLE {facts} AS SELECT i AS id, i % 7 AS grp, "
                f"CAST(i AS DOUBLE) / 4 AS amount FROM range({FACT_ROWS}) t(i)"
            )
            sql = f"SELECT grp, count(*), sum(id) FROM {facts} GROUP BY grp ORDER BY grp"
            rows = self.remote.query(sql).rows
            expected = [
                (group, len(range(group, FACT_ROWS, 7)), sum(range(group, FACT_ROWS, 7)))
                for group in range(7)
            ]
            _expect([tuple(row) for row in rows] == expected, "grouped aggregates differ")
            plan = self.remote.explain(sql)
            _expect(bool(plan.remote_operators), "the plan shows no MotherDuck (R) operators")
            return f"grouped aggregate over {FACT_ROWS:,} rows; remote operators: " + ", ".join(
                plan.remote_operators
            )

        return _run(Capability.COLUMNAR_ANALYTICS, "grouped-aggregate", body)

    def vectors(self) -> list[ProbeResult]:
        vectors = vector.synthetic_vectors(VECTOR_COUNT, DIMENSIONS, seed=VECTOR_SEED)
        table = self.table(VECTORS)

        def storage() -> str:
            self.hybrid.execute(
                f"CREATE OR REPLACE TABLE {table} (id INTEGER, embedding DOUBLE[{DIMENSIONS}])"
            )
            placeholders = ", ".join("(?, ?)" for _ in vectors)
            parameters: list[object] = []
            for index, item in enumerate(vectors):
                parameters.extend((index, list(item)))
            self.hybrid.execute(f"INSERT INTO {table} VALUES {placeholders}", parameters)
            stored = {
                int(row[0]): tuple(row[1])
                for row in self.remote.query(f"SELECT id, embedding FROM {table}").rows
            }
            _expect(stored == dict(enumerate(vectors)), "stored vectors differ from the source")
            return f"{VECTOR_COUNT} synthetic DOUBLE[{DIMENSIONS}] vectors round-tripped exactly"

        def similarity() -> str:
            query = list(vectors[0])
            rows = self.remote.query(
                f"SELECT id, array_cosine_similarity(embedding, CAST(? AS DOUBLE[{DIMENSIONS}])) "
                f"AS score FROM {table} ORDER BY score DESC, id LIMIT 5",
                (query,),
            ).rows
            expected = vector.nearest(query, vectors, 5, "cosine")
            _expect(len(rows) == 5 and rows[0][0] == 0, "the query vector was not ranked first")
            _expect(
                all(
                    abs(float(row[1]) - (1.0 - distance)) <= 1e-9
                    for row, (_, distance) in zip(rows, expected, strict=True)
                ),
                "cosine scores differ from the exact computation",
            )
            return "array_cosine_similarity top-5 matches Python to 1e-9"

        first = _run(Capability.VECTOR_STORAGE, "double-arrays", storage)
        if first.status != "verified":
            return [first]
        return [first, _run(Capability.VECTOR_SIMILARITY, "array-cosine", similarity)]

    def hybrid_join(self) -> ProbeResult:
        def body() -> str:
            pa = import_module("pyarrow")
            local = pa.table({"id": pa.array(range(0, FACT_ROWS, 1000), type=pa.int64())})
            sql = f"SELECT count(*) FROM __dpl_local_ids l JOIN {self.table(FACTS)} f USING (id)"
            self.hybrid.register("__dpl_local_ids", local)
            try:
                matched = self.hybrid.scalar(sql)
                plan = self.hybrid.explain(sql)
            finally:
                self.hybrid.unregister("__dpl_local_ids")
            _expect(matched == local.num_rows, "the local-to-remote join lost rows")
            _expect(plan.runs == "local and remote", f"the join plan runs {plan.runs}")
            return (
                f"a local Arrow table joined a MotherDuck table ({matched} rows; plan: {plan.runs})"
            )

        return _run(Capability.HYBRID_EXECUTION, "local-remote-join", body)

    def policy_guards(self) -> list[ProbeResult]:
        def local_guard() -> str:
            engine = AnalyticalEngine.local()
            try:
                engine.query(f"ATTACH 'md:{self.settings.database}'")
            except AnalyticalError as error:
                _expect("refuses MotherDuck" in error.category, "refused for another reason")
                return "the local policy refused a MotherDuck attach before execution"
            finally:
                engine.close()
            raise ProbeMismatch("the local policy executed a MotherDuck reference")

        def saas_isolation() -> str:
            try:
                self.remote.query("SELECT count(*) FROM read_csv('dpl-saas-mode-probe.csv')")
            except AnalyticalError as error:
                _expect(error.kind == "PermissionException", f"refused with {error.kind}")
                return "SaaS mode refused a local file read (PermissionException)"
            raise ProbeMismatch("the remote policy read a local file")

        return [
            _run(Capability.HYBRID_EXECUTION, "local-policy-guard", local_guard),
            _run(Capability.HYBRID_EXECUTION, "remote-saas-isolation", saas_isolation),
        ]

    def lakehouse_extensions(self) -> dict[str, object]:
        """The client's ``iceberg`` and ``ducklake`` extensions (SaaS mode refuses the listing)."""
        try:
            rows = self.hybrid.query(
                "SELECT extension_name, installed, loaded FROM duckdb_extensions() "
                "WHERE extension_name IN ('iceberg', 'ducklake') ORDER BY extension_name"
            ).rows
        except AnalyticalError as error:
            return {"error": error.category, "error_kind": error.kind}
        return {
            str(name): {"installed": bool(installed), "loaded": bool(loaded)}
            for name, installed, loaded in rows
        }

    def cleanup(self) -> list[str]:
        dropped: list[str] = []
        for name in PROBE_TABLES:
            self.hybrid.execute(f"DROP TABLE IF EXISTS {self.table(name)}")
            dropped.append(name)
        return dropped


@dataclass(frozen=True, slots=True)
class CapabilityReport:
    results: tuple[ProbeResult, ...]
    server: Mapping[str, object]
    investigations: Mapping[str, object]

    def outcome(self, capability: Capability) -> str:
        statuses = [item.status for item in self.results if item.capability is capability]
        if not statuses:
            return "skipped"
        if "failed" in statuses:
            return "failed"
        return "verified" if "verified" in statuses else "skipped"

    def describe(self) -> dict[str, object]:
        registry = provider(PROVIDER_ID)
        return {
            "provider": PROVIDER_ID,
            "server": dict(self.server),
            "capabilities": {
                capability.value: {
                    "documented": registry.evidence(capability).value,
                    "probe": self.outcome(capability),
                }
                for capability in Capability
                if registry.evidence(capability).value != "unknown"
                or any(item.capability is capability for item in self.results)
            },
            "probes": [item.describe() for item in self.results],
            "investigations": dict(self.investigations),
        }


def discover(
    settings: MotherDuckSettings, remote: AnalyticalEngine, hybrid: AnalyticalEngine
) -> CapabilityReport:
    if remote.policy is not Policy.REMOTE or hybrid.policy is not Policy.HYBRID:
        raise ValueError("discover needs one remote and one hybrid engine.")
    probes = Probes(settings, remote, hybrid)
    (row,) = remote.query("SELECT version(), md_version()").rows
    results: list[ProbeResult] = []
    try:
        results.append(probes.relational())
        results.extend(probes.policy_guards())
        results.append(probes.json_documents())
        results.append(probes.transactions())
        columnar = probes.columnar()
        results.append(columnar)
        if columnar.status == "verified":
            results.append(probes.hybrid_join())
        results.extend(probes.vectors())
        investigations = {
            "client_lakehouse_extensions": probes.lakehouse_extensions(),
            "ducklake": "documented (CREATE DATABASE ... (TYPE DUCKLAKE)); not provisioned",
            "iceberg": "documented (iceberg_scan, REST catalogues); no R2 secret in MotherDuck",
        }
    finally:
        probes.cleanup()
    return CapabilityReport(
        tuple(results), {"duckdb": row[0], "motherduck_extension": row[1]}, investigations
    )
