"""Capability discovery for TiDB: what is documented, kept apart from what a probe verified.

Probes run against the configured database and report only value-free facts. Reader probes
use functions and need no tables. Writer probes use small, permanent tables named
``dpl_probe_*`` (the writer holds no ``DROP``/``DELETE``, so they are reused, never removed):

* ``dpl_probe_events`` - two committed rows per run (transactions: rollback and atomicity);
* ``dpl_probe_documents`` - three JSON documents per run;
* ``dpl_probe_vectors`` - 64 synthetic 8-dimensional vectors, written once;
* ``dpl_probe_texts`` - eight short synthetic sentences, written once (full-text search).

A failed probe never changes the registry: it is reported with its MySQL error number.
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from data_platform_core.config.providers import Capability

from data_platform_connectors.providers.registry import provider
from data_platform_connectors.relational.mysql.client import (
    MySQLClient,
    MySQLError,
    as_int,
    quote_identifier,
)
from data_platform_connectors.relational.tidb import vector
from data_platform_connectors.relational.tidb.settings import PROVIDER_ID

Status = Literal["verified", "failed", "skipped"]

EVENTS = "dpl_probe_events"
DOCUMENTS = "dpl_probe_documents"
VECTORS = "dpl_probe_vectors"
TEXTS = "dpl_probe_texts"
DIMENSIONS = 8
VECTOR_COUNT = 64
VECTOR_INDEX = "vidx_probe_cosine"
_TEXTS = (
    "alpha harbour gross domestic product",
    "bravo population census estimate",
    "charlie harbour freight tonnage",
    "delta wage median weekly pay",
    "echo gross value added industry",
    "foxtrot harbour passenger arrivals",
    "golf population ageing ratio",
    "hotel inflation consumer prices",
)


@dataclass(frozen=True, slots=True)
class ProbeResult:
    capability: Capability
    probe: str
    status: Status
    detail: str
    error_code: int | None = None
    elapsed_ms: float = 0.0

    def describe(self) -> dict[str, object]:
        return {
            "capability": self.capability.value,
            "probe": self.probe,
            "status": self.status,
            "detail": self.detail,
            "error_code": self.error_code,
            "elapsed_ms": round(self.elapsed_ms, 1),
        }


def _run(capability: Capability, probe: str, body: Callable[[], str]) -> ProbeResult:
    started = time.perf_counter()
    try:
        detail = body()
    except MySQLError as error:
        return ProbeResult(
            capability,
            probe,
            "failed",
            error.category,
            error.code,
            (time.perf_counter() - started) * 1000,
        )
    except ProbeMismatch as error:
        return ProbeResult(
            capability, probe, "failed", str(error), None, (time.perf_counter() - started) * 1000
        )
    return ProbeResult(
        capability, probe, "verified", detail, None, (time.perf_counter() - started) * 1000
    )


class ProbeMismatch(RuntimeError):
    """A probe ran but the database returned something other than expected."""


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise ProbeMismatch(message)


# Reader probes: functions only, no tables -------------------------------------------------


def probe_relational(reader: MySQLClient) -> ProbeResult:
    def body() -> str:
        version = reader.server_version()
        _expect("TiDB" in version, "the server does not identify as TiDB")
        (row,) = reader.query("SELECT 6 * 7, DATABASE()")
        _expect(as_int(row[0]) == 42, "arithmetic returned an unexpected value")
        return f"server {version}"

    return _run(Capability.RELATIONAL_SQL, "select", body)


def probe_json_functions(reader: MySQLClient) -> ProbeResult:
    def body() -> str:
        document = json.dumps({"kind": "gdp", "tags": [1, 2, 3], "nested": {"value": 7.5}})
        (row,) = reader.query(
            "SELECT JSON_UNQUOTE(JSON_EXTRACT(%s, '$.kind')), JSON_EXTRACT(%s, '$.nested.value'),"
            " JSON_CONTAINS(%s, '2', '$.tags'), JSON_VALID(%s)",
            (document, document, document, "not json"),
        )
        _expect(row[0] == "gdp", "JSON_EXTRACT returned an unexpected value")
        _expect(float(str(row[1])) == 7.5, "JSON number extraction differs")
        _expect(as_int(row[2]) == 1 and as_int(row[3]) == 0, "JSON predicates differ")
        return "JSON_EXTRACT, JSON_CONTAINS and JSON_VALID behave as documented"

    return _run(Capability.JSON_DOCUMENTS, "json-functions", body)


def probe_vector_functions(reader: MySQLClient) -> ProbeResult:
    def body() -> str:
        a, b = vector.synthetic_vectors(2, DIMENSIONS, seed="function-probe")
        (row,) = reader.query(
            "SELECT VEC_COSINE_DISTANCE(%s, %s), VEC_L2_DISTANCE(%s, %s), VEC_DIMS(%s)",
            (
                vector.vector_literal(a),
                vector.vector_literal(b),
                vector.vector_literal(a),
                vector.vector_literal(b),
                vector.vector_literal(a),
            ),
        )
        _expect(
            abs(float(str(row[0])) - vector.cosine_distance(a, b)) < 1e-5,
            "cosine distance differs from the exact value",
        )
        _expect(
            abs(float(str(row[1])) - vector.l2_distance(a, b)) < 1e-5,
            "L2 distance differs from the exact value",
        )
        _expect(as_int(row[2]) == DIMENSIONS, "VEC_DIMS differs")
        return "VEC_COSINE_DISTANCE and VEC_L2_DISTANCE match exact values within 1e-5"

    return _run(Capability.VECTOR_SIMILARITY, "vector-functions", body)


def probe_read_only(reader: MySQLClient) -> ProbeResult:
    """The reader identity must be refused a write by the server itself."""

    def body() -> str:
        raw = reader.without_statement_check()
        try:
            raw.execute(f"CREATE TABLE {quote_identifier('dpl_probe_reader_denied')} (id INT)")
        except MySQLError as error:
            _expect(error.code in {1142, 1044, 1227}, "the write failed for another reason")
            return f"the server refused a write by the reader (MySQL error {error.code})"
        finally:
            raw.close()
        raise ProbeMismatch("the reader identity was able to create a table")

    return _run(Capability.RELATIONAL_SQL, "reader-cannot-write", body)


# Writer probes: small permanent tables ---------------------------------------------------


def _ensure_tables(writer: MySQLClient) -> None:
    writer.execute(
        f"CREATE TABLE IF NOT EXISTS {quote_identifier(EVENTS)} ("
        "`run_id` CHAR(32) NOT NULL, `seq` INT NOT NULL, PRIMARY KEY (`run_id`, `seq`))"
    )
    writer.execute(
        f"CREATE TABLE IF NOT EXISTS {quote_identifier(DOCUMENTS)} ("
        "`run_id` CHAR(32) NOT NULL, `id` INT NOT NULL, `doc` JSON NOT NULL, "
        "PRIMARY KEY (`run_id`, `id`))"
    )
    writer.execute(
        f"CREATE TABLE IF NOT EXISTS {quote_identifier(VECTORS)} ("
        f"`id` INT NOT NULL PRIMARY KEY, `embedding` {vector.column_type(DIMENSIONS)} NOT NULL)"
    )
    writer.execute(
        f"CREATE TABLE IF NOT EXISTS {quote_identifier(TEXTS)} ("
        "`id` INT NOT NULL PRIMARY KEY, `body` TEXT NOT NULL)"
    )


def probe_transactions(writer: MySQLClient, run_id: str) -> ProbeResult:
    def count() -> int:
        rows = writer.query(
            f"SELECT COUNT(*) FROM {quote_identifier(EVENTS)} WHERE `run_id` = %s", (run_id,)
        )
        return as_int(rows[0][0])

    def body() -> str:
        try:
            with writer.transaction() as transaction:
                transaction.insert_many(EVENTS, ("run_id", "seq"), [(run_id, 1)])
                raise _Rollback()
        except _Rollback:
            pass
        _expect(count() == 0, "a rolled-back insert is visible")
        writer.insert_batches(EVENTS, ("run_id", "seq"), [(run_id, 1), (run_id, 2)])
        _expect(count() == 2, "committed rows are missing")
        try:
            with writer.transaction() as transaction:
                transaction.insert_many(EVENTS, ("run_id", "seq"), [(run_id, 3)])
                transaction.insert_many(EVENTS, ("run_id", "seq"), [(run_id, 1)])
        except MySQLError as error:
            _expect(error.code == 1062, "the duplicate failed for another reason")
        _expect(count() == 2, "a failed transaction left a partial write")
        return "rollback, commit and all-or-nothing failure behave as documented"

    return _run(Capability.TRANSACTIONS, "rollback-commit-atomicity", body)


class _Rollback(Exception):
    pass


def probe_json_storage(writer: MySQLClient, run_id: str) -> ProbeResult:
    def body() -> str:
        documents = [
            (run_id, 1, json.dumps({"kind": "gdp", "year": 2020, "tags": ["a", "b"]})),
            (run_id, 2, json.dumps({"kind": "population", "year": 2021, "tags": ["b"]})),
            (run_id, 3, json.dumps({"kind": "gdp", "year": 2022, "tags": []})),
        ]
        writer.insert_batches(DOCUMENTS, ("run_id", "id", "doc"), documents)
        rows = writer.query(
            f"SELECT `id` FROM {quote_identifier(DOCUMENTS)} WHERE `run_id` = %s "
            "AND `doc`->>'$.kind' = 'gdp' AND JSON_CONTAINS(`doc`->'$.tags', '\"a\"') "
            "ORDER BY `id`",
            (run_id,),
        )
        _expect([as_int(row[0]) for row in rows] == [1], "JSON path filtering differs")
        return "JSON column storage, ->> paths and JSON_CONTAINS filters behave as documented"

    return _run(Capability.JSON_DOCUMENTS, "json-column", body)


def _stored_vectors(client: MySQLClient) -> list[vector.Vector]:
    rows = client.query(f"SELECT `id`, `embedding` FROM {quote_identifier(VECTORS)} ORDER BY `id`")
    return [vector.float32(vector.parse_vector(row[1])) for row in rows]


def probe_vector_storage(writer: MySQLClient, reader: MySQLClient) -> ProbeResult:
    expected = vector.synthetic_vectors(VECTOR_COUNT, DIMENSIONS, seed="probe")

    def body() -> str:
        if not _stored_vectors(writer):
            writer.insert_batches(
                VECTORS,
                ("id", "embedding"),
                [(index, vector.vector_literal(item)) for index, item in enumerate(expected)],
            )
        stored = _stored_vectors(reader)
        _expect(stored == expected, "stored vectors differ from the synthetic source")
        return f"{VECTOR_COUNT} {DIMENSIONS}-dimensional vectors round-trip exactly"

    return _run(Capability.VECTOR_STORAGE, "vector-column", body)


def probe_vector_search(reader: MySQLClient) -> ProbeResult:
    expected = vector.synthetic_vectors(VECTOR_COUNT, DIMENSIONS, seed="probe")

    def body() -> str:
        query, k = expected[5], 5
        literal = vector.vector_literal(query)
        rows = reader.query(
            vector.knn_sql(VECTORS, "id", "embedding", "cosine", k), (literal, literal)
        )
        exact = vector.nearest(query, expected, k, "cosine")
        _expect(
            [as_int(row[0]) for row in rows][:1] == [5], "the query vector is not its own nearest"
        )
        _expect(
            all(
                abs(float(str(row[1])) - want) < 1e-5
                for row, (_, want) in zip(rows, exact, strict=True)
            ),
            "k-NN distances differ from the exact ranking",
        )
        return f"exact k-NN (k={k}) by cosine distance matches a brute-force ranking"

    return _run(Capability.VECTOR_SIMILARITY, "knn-query", body)


def tiflash_available(reader: MySQLClient, table: str, wait_seconds: float) -> bool:
    deadline = time.monotonic() + wait_seconds
    while True:
        rows = reader.query(
            "SELECT AVAILABLE, PROGRESS FROM information_schema.TIFLASH_REPLICA "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
            (table,),
        )
        if rows and as_int(rows[0][0]) == 1 and float(str(rows[0][1])) >= 1.0:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(5)


def set_tiflash_replica(writer: MySQLClient, table: str) -> None:
    """Ask for one TiFlash replica (Starter manages the physical replica count)."""
    rows = writer.query(
        "SELECT REPLICA_COUNT FROM information_schema.TIFLASH_REPLICA "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
        (table,),
    )
    if not rows or as_int(rows[0][0]) < 1:
        writer.execute(f"ALTER TABLE {quote_identifier(table)} SET TIFLASH REPLICA 1")


def explain(client: MySQLClient, sql: str, params: tuple[object, ...] = ()) -> str:
    """The plan text (operators and tasks) of a read."""
    rows = client.query("EXPLAIN " + sql, params or None)
    return "\n".join(" ".join(str(cell) for cell in row) for row in rows)


def probe_columnar(writer: MySQLClient, reader: MySQLClient, wait_seconds: float) -> ProbeResult:
    def body() -> str:
        set_tiflash_replica(writer, VECTORS)
        _expect(
            tiflash_available(reader, VECTORS, wait_seconds),
            f"the TiFlash replica was not available within {wait_seconds:.0f} s",
        )
        sql = (
            f"SELECT /*+ READ_FROM_STORAGE(TIFLASH[{VECTORS}]) */ COUNT(*), SUM(`id`) "
            f"FROM {quote_identifier(VECTORS)}"
        )
        plan = explain(reader, sql).lower()
        _expect("tiflash" in plan, "the plan does not read from TiFlash")
        (row,) = reader.query(sql)
        _expect(as_int(row[0]) == VECTOR_COUNT, "the TiFlash count differs")
        return "a TiFlash replica became available and served a hinted aggregate"

    return _run(Capability.COLUMNAR_ANALYTICS, "tiflash-replica", body)


def probe_vector_index(writer: MySQLClient, reader: MySQLClient) -> ProbeResult:
    expected = vector.synthetic_vectors(VECTOR_COUNT, DIMENSIONS, seed="probe")

    def body() -> str:
        indexes = writer.query(
            "SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
            (VECTORS,),
        )
        if VECTOR_INDEX not in {str(row[0]) for row in indexes}:
            writer.execute(vector.index_sql(VECTORS, VECTOR_INDEX, "embedding", "cosine"))
        literal = vector.vector_literal(expected[9])
        sql = vector.knn_sql(VECTORS, "id", "embedding", "cosine", 5)
        plan = explain(reader, sql, (literal, literal))
        _expect("annindex" in plan.lower(), "the k-NN plan does not use the vector index")
        rows = reader.query(sql, (literal, literal))
        _expect(as_int(rows[0][0]) == 9, "the indexed search missed the exact match")
        return "an HNSW cosine index exists and the k-NN plan uses it (annIndex)"

    return _run(Capability.VECTOR_INDEX, "hnsw-index", body)


def probe_full_text(writer: MySQLClient, reader: MySQLClient, wait_seconds: float) -> ProbeResult:
    def matches() -> list[int]:
        rows = reader.query(
            f"SELECT `id` FROM {quote_identifier(TEXTS)} "
            "WHERE fts_match_word('harbour', `body`) ORDER BY `id`"
        )
        return [as_int(row[0]) for row in rows]

    def body() -> str:
        if not writer.query(f"SELECT 1 FROM {quote_identifier(TEXTS)} LIMIT 1"):
            writer.insert_batches(TEXTS, ("id", "body"), list(enumerate(_TEXTS)))
        indexes = writer.query(
            "SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s",
            (TEXTS,),
        )
        if "ft_body" not in {str(row[0]) for row in indexes}:
            writer.execute(
                f"ALTER TABLE {quote_identifier(TEXTS)} ADD FULLTEXT INDEX `ft_body` (`body`) "
                "WITH PARSER STANDARD ADD_COLUMNAR_REPLICA_ON_DEMAND"
            )
        deadline = time.monotonic() + wait_seconds
        found = matches()
        while found != [0, 2, 5] and time.monotonic() < deadline:
            time.sleep(5)
            found = matches()
        _expect(found == [0, 2, 5], "full-text matches differ")
        return "a FULLTEXT index answered fts_match_word with the expected rows"

    return _run(Capability.FULL_TEXT_SEARCH, "fulltext-index", body)


@dataclass(frozen=True, slots=True)
class CapabilityReport:
    results: tuple[ProbeResult, ...]

    def observed(self, capability: Capability) -> Status:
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
            "capabilities": {
                capability.value: {
                    "documented": registry.evidence(capability).value,
                    "observed": self.observed(capability),
                }
                for capability in Capability
                if capability in registry.capabilities
                or any(item.capability is capability for item in self.results)
            },
            "probes": [item.describe() for item in self.results],
        }


def discover(
    reader: MySQLClient,
    writer: MySQLClient | None = None,
    *,
    tiflash: bool = False,
    wait_seconds: float = 300.0,
) -> CapabilityReport:
    """Run reader probes, then writer probes when a writer is given."""
    results = [
        probe_relational(reader),
        probe_read_only(reader),
        probe_json_functions(reader),
        probe_vector_functions(reader),
    ]
    if writer is not None:
        run_id = uuid.uuid4().hex
        setup = _run(Capability.RELATIONAL_SQL, "probe-tables", lambda: _setup(writer))
        results.append(setup)
        if setup.status == "verified":
            results.extend(
                (
                    probe_transactions(writer, run_id),
                    probe_json_storage(writer, run_id),
                    probe_vector_storage(writer, reader),
                    probe_vector_search(reader),
                    probe_full_text(writer, reader, wait_seconds),
                )
            )
            if tiflash:
                columnar = probe_columnar(writer, reader, wait_seconds)
                results.append(columnar)
                if columnar.status == "verified":
                    results.append(probe_vector_index(writer, reader))
    return CapabilityReport(tuple(results))


def _setup(writer: MySQLClient) -> str:
    _ensure_tables(writer)
    return "probe tables exist"
