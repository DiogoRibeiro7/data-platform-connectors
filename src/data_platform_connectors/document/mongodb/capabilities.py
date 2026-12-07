"""Capability discovery for MongoDB: documented claims kept apart from what a probe verified.

Probes write only to collections named ``dpl_probe_*`` in the configured database and drop
them (and any search index they created) when the run ends, so a run leaves nothing behind.
Every vector is synthetic (:func:`data_platform_connectors.vector.synthetic_vectors`, with the
seed :data:`VECTOR_SEED`); no embedding service is called.

Atlas Search and Atlas Vector Search are opt-in (``search=True``): on a Free cluster they
share a limit of three indexes, so each probe creates one index, uses it and drops it, and is
skipped when the limit is already reached. A failed probe is reported with its MongoDB code
and never changes the registry.
"""

from __future__ import annotations

import math
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from data_platform_core.config.providers import Capability

from data_platform_connectors import vector
from data_platform_connectors.document.mongodb.store import (
    MongoDocumentStore,
    MongoStoreError,
    guard,
)
from data_platform_connectors.providers.registry import provider

Status = Literal["verified", "failed", "skipped"]

PROBE_PREFIX = "dpl_probe_"
DOCUMENTS = "dpl_probe_documents"
VALIDATED = "dpl_probe_validated"
EVENTS = "dpl_probe_events"
TEXTS = "dpl_probe_texts"
VECTORS = "dpl_probe_vectors"
PROBE_COLLECTIONS = (DOCUMENTS, VALIDATED, EVENTS, TEXTS, VECTORS)
SEARCH_INDEX = "dpl_probe_search"
VECTOR_INDEX = "dpl_probe_vector"
SEARCH_INDEX_LIMIT = 3
DIMENSIONS = 8
VECTOR_COUNT = 32
VECTOR_SEED = "dpl-probe"
"""Seed of the synthetic probe vectors, read on every call: a deployment may set its own."""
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


class ProbeMismatch(RuntimeError):
    """A probe ran but the server returned something other than expected."""


class ProbeSkipped(RuntimeError):
    """A probe could not run safely (for example, the search index limit is reached)."""


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise ProbeMismatch(message)


def _run(capability: Capability, probe: str, body: Callable[[], str]) -> ProbeResult:
    started = time.perf_counter()

    def elapsed() -> float:
        return (time.perf_counter() - started) * 1000

    try:
        detail = body()
    except MongoStoreError as error:
        return ProbeResult(capability, probe, "failed", error.category, error.code, elapsed())
    except ProbeMismatch as error:
        return ProbeResult(capability, probe, "failed", str(error), None, elapsed())
    except ProbeSkipped as error:
        return ProbeResult(capability, probe, "skipped", str(error), None, elapsed())
    return ProbeResult(capability, probe, "verified", detail, None, elapsed())


def _fresh(store: MongoDocumentStore, name: str, **options: Any) -> Any:
    """Drop and recreate one probe collection."""
    if not name.startswith(PROBE_PREFIX):
        raise ValueError("Only probe collections are dropped.")
    with guard("prepare probe collection"):
        store.database.drop_collection(name)
        store.database.create_collection(name, **options)
    return store.database[name]


# Probes -----------------------------------------------------------------------------------


def probe_crud(store: MongoDocumentStore) -> ProbeResult:
    def body() -> str:
        collection = _fresh(store, DOCUMENTS)
        with guard("crud"):
            collection.insert_one({"_id": "probe-1", "kind": "gdp", "value": 1.5, "tags": ["a"]})
            found = collection.find_one({"_id": "probe-1"})
            updated = collection.update_one({"_id": "probe-1"}, {"$set": {"value": 2.5}})
            after = collection.find_one({"_id": "probe-1"}, {"value": 1})
            deleted = collection.delete_one({"_id": "probe-1"})
            remaining = collection.count_documents({})
        _expect(found is not None and found.get("kind") == "gdp", "insert/find differs")
        _expect(
            updated.modified_count == 1 and after is not None and after.get("value") == 2.5,
            "update differs",
        )
        _expect(deleted.deleted_count == 1 and remaining == 0, "delete differs")
        return "insert, find, update and delete of one document"

    return _run(Capability.DOCUMENT_STORE, "crud", body)


def probe_validation(store: MongoDocumentStore) -> ProbeResult:
    def body() -> str:
        schema = {
            "bsonType": "object",
            "required": ["_id", "n"],
            "additionalProperties": False,
            "properties": {"_id": {"bsonType": "string"}, "n": {"bsonType": "int"}},
        }
        collection = _fresh(
            store,
            VALIDATED,
            validator={"$jsonSchema": schema},
            validationLevel="strict",
            validationAction="error",
        )
        with guard("validated insert"):
            collection.insert_one({"_id": "ok", "n": 1})
        try:
            with guard("invalid insert"):
                collection.insert_one({"_id": "bad", "n": "one"})
        except MongoStoreError as error:
            _expect(error.code == 121, "the invalid document was refused with another code")
        else:
            raise ProbeMismatch("an invalid document was accepted")
        _expect(dict(store.validator(VALIDATED) or {}) == schema, "validator read-back differs")
        return "$jsonSchema with validationAction=error refused an invalid document (121)"

    return _run(Capability.DOCUMENT_STORE, "json-schema-validation", body)


def probe_aggregation(store: MongoDocumentStore) -> ProbeResult:
    def body() -> str:
        collection = _fresh(store, DOCUMENTS)
        rows = [{"_id": f"a{index}", "group": index % 3, "value": index} for index in range(30)]
        with guard("aggregation"):
            collection.insert_many(rows)
            result = list(
                collection.aggregate(
                    [
                        {"$match": {"value": {"$gte": 0}}},
                        {
                            "$group": {
                                "_id": "$group",
                                "n": {"$sum": 1},
                                "total": {"$sum": "$value"},
                            }
                        },
                        {"$sort": {"_id": 1}},
                    ]
                )
            )
        expected = [
            {"_id": group, "n": 10, "total": sum(i for i in range(30) if i % 3 == group)}
            for group in range(3)
        ]
        _expect([dict(item) for item in result] == expected, "the grouped totals differ")
        return "$match, $group and $sort over 30 documents"

    return _run(Capability.JSON_DOCUMENTS, "aggregation", body)


def probe_transactions(store: MongoDocumentStore) -> ProbeResult:
    def body() -> str:
        collection = _fresh(store, EVENTS)

        def commit(session: Any) -> None:
            collection.insert_one({"_id": "t1", "step": 1}, session=session)
            collection.insert_one({"_id": "t2", "step": 2}, session=session)

        with guard("transaction"):
            with store.client.start_session() as session:
                session.with_transaction(commit)
            with store.client.start_session() as session:
                session.start_transaction()
                collection.insert_one({"_id": "t3", "step": 3}, session=session)
                session.abort_transaction()
            ids = sorted(item["_id"] for item in collection.find({}, {"_id": 1}))
        _expect(ids == ["t1", "t2"], "committed and aborted writes differ from expectation")
        return "a two-document transaction committed; an aborted one left nothing"

    return _run(Capability.TRANSACTIONS, "multi-document", body)


def probe_change_streams(store: MongoDocumentStore, wait_seconds: float = 15.0) -> ProbeResult:
    def body() -> str:
        collection = _fresh(store, EVENTS)
        event: Mapping[str, Any] | None = None
        with guard("change stream"), collection.watch(max_await_time_ms=500) as stream:
            collection.insert_one({"_id": "cs-1", "kind": "insert"})
            deadline = time.monotonic() + wait_seconds
            while event is None and time.monotonic() < deadline:
                event = stream.try_next()
        _expect(event is not None, "no change event arrived in time")
        assert event is not None
        _expect(event.get("operationType") == "insert", "the event type differs")
        _expect(event.get("documentKey", {}).get("_id") == "cs-1", "the event key differs")
        _expect("_id" in event, "the event has no resume token")
        return "an insert produced a change event with a resume token"

    return _run(Capability.CHANGE_STREAMS, "change-stream", body)


def probe_text_index(store: MongoDocumentStore) -> ProbeResult:
    def body() -> str:
        collection = _fresh(store, TEXTS)
        with guard("text index"):
            collection.insert_many(
                [{"_id": f"t{index}", "body": text} for index, text in enumerate(_TEXTS)]
            )
            collection.create_index([("body", "text")], name="body_text")
            found = sorted(
                item["_id"] for item in collection.find({"$text": {"$search": "harbour"}})
            )
        _expect(found == ["t0", "t2", "t5"], "the text search matched other documents")
        return "a text index matched 3 of 8 synthetic sentences"

    return _run(Capability.FULL_TEXT_SEARCH, "text-index", body)


def _vectors() -> list[tuple[float, ...]]:
    return vector.synthetic_vectors(VECTOR_COUNT, DIMENSIONS, seed=VECTOR_SEED)


def probe_vector_storage(store: MongoDocumentStore) -> ProbeResult:
    def body() -> str:
        vectors = _vectors()
        collection = _fresh(store, VECTORS)
        with guard("vector storage"):
            collection.insert_many(
                [{"_id": index, "embedding": list(item)} for index, item in enumerate(vectors)]
            )
            stored = {item["_id"]: tuple(item["embedding"]) for item in collection.find({})}
        _expect(stored == dict(enumerate(vectors)), "stored vectors differ from the source")
        return f"{VECTOR_COUNT} synthetic {DIMENSIONS}-dimensional vectors round-tripped exactly"

    return _run(Capability.VECTOR_STORAGE, "double-arrays", body)


def similarity_pipeline(query: list[float], k: int) -> list[dict[str, object]]:
    """Exact cosine similarity in an aggregation pipeline (no index)."""
    dims = len(query)
    query_norm = math.sqrt(sum(value * value for value in query))

    def reduce(expression: object) -> dict[str, object]:
        return {
            "$reduce": {
                "input": {"$range": [0, dims]},
                "initialValue": 0.0,
                "in": {"$add": ["$$value", expression]},
            }
        }

    element = {"$arrayElemAt": ["$embedding", "$$this"]}
    dot = reduce({"$multiply": [element, {"$arrayElemAt": [query, "$$this"]}]})
    norm = {"$sqrt": reduce({"$multiply": [element, element]})}
    return [
        {"$project": {"score": {"$divide": [dot, {"$multiply": [norm, query_norm]}]}}},
        {"$sort": {"score": -1, "_id": 1}},
        {"$limit": k},
    ]


def probe_exact_similarity(store: MongoDocumentStore, k: int = 5) -> ProbeResult:
    def body() -> str:
        vectors = _vectors()
        query = list(vectors[0])
        collection = store.database[VECTORS]
        with guard("exact similarity"):
            if collection.count_documents({}) != VECTOR_COUNT:
                raise ProbeSkipped("vector storage did not complete")
            found = list(collection.aggregate(similarity_pipeline(query, k)))
        expected = vector.nearest(query, vectors, k, "cosine")
        server = [float(item["score"]) for item in found]
        local = [1.0 - distance for _, distance in expected]
        _expect(len(server) == k, "fewer results than requested")
        _expect(
            all(abs(a - b) <= 1e-9 for a, b in zip(server, local, strict=True)),
            "server cosine scores differ from the exact computation",
        )
        _expect(found[0]["_id"] == 0, "the query vector is not its own nearest neighbour")
        return f"exact cosine top-{k} in an aggregation pipeline matches Python to 1e-9"

    return _run(Capability.VECTOR_SIMILARITY, "aggregation-cosine", body)


def search_index_total(store: MongoDocumentStore) -> int:
    """Atlas Search and Vector Search indexes in every database this login can list."""
    total = 0
    with guard("list search indexes"):
        for database in store.client.list_database_names():
            if database in {"admin", "local", "config"}:
                continue
            handle = store.client[database]
            for name in handle.list_collection_names(filter={"type": "collection"}):
                if name.startswith("system."):
                    continue
                total += len(list(handle[name].list_search_indexes()))
    return total


def _await_queryable(collection: Any, name: str, wait_seconds: float) -> None:
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        with guard("search index status"):
            found = list(collection.list_search_indexes(name))
        if found and found[0].get("queryable") is True:
            return
        if found and found[0].get("status") == "FAILED":
            raise ProbeMismatch("the search index build failed")
        time.sleep(5)
    raise ProbeMismatch(f"the search index was not queryable within {wait_seconds:.0f} s")


def _drop_search_index(collection: Any, name: str) -> None:
    try:
        with guard("drop search index"):
            if list(collection.list_search_indexes(name)):
                collection.drop_search_index(name)
    except MongoStoreError:
        pass  # Dropping the collection at the end removes it as well.


def probe_atlas_search(store: MongoDocumentStore, wait_seconds: float) -> ProbeResult:
    def body() -> str:
        if search_index_total(store) >= SEARCH_INDEX_LIMIT:
            raise ProbeSkipped("the Free cluster's three search indexes are in use")
        collection = store.database[TEXTS]
        with guard("create search index"):
            if collection.count_documents({}) != len(_TEXTS):
                raise ProbeSkipped("the text probe did not complete")
            collection.create_search_index(
                {"name": SEARCH_INDEX, "definition": {"mappings": {"dynamic": True}}}
            )
        try:
            _await_queryable(collection, SEARCH_INDEX, wait_seconds)
            with guard("$search"):
                found = sorted(
                    item["_id"]
                    for item in collection.aggregate(
                        [
                            {
                                "$search": {
                                    "index": SEARCH_INDEX,
                                    "text": {"query": "harbour", "path": "body"},
                                }
                            },
                            {"$project": {"_id": 1}},
                        ]
                    )
                )
        finally:
            _drop_search_index(collection, SEARCH_INDEX)
        _expect(found == ["t0", "t2", "t5"], "$search matched other documents")
        return "an Atlas Search index served $search; the index was then dropped"

    return _run(Capability.FULL_TEXT_SEARCH, "atlas-search", body)


def probe_vector_search(store: MongoDocumentStore, wait_seconds: float) -> ProbeResult:
    def body() -> str:
        if search_index_total(store) >= SEARCH_INDEX_LIMIT:
            raise ProbeSkipped("the Free cluster's three search indexes are in use")
        vectors = _vectors()
        collection = store.database[VECTORS]
        with guard("create vector index"):
            if collection.count_documents({}) != VECTOR_COUNT:
                raise ProbeSkipped("vector storage did not complete")
            collection.create_search_index(
                {
                    "name": VECTOR_INDEX,
                    "type": "vectorSearch",
                    "definition": {
                        "fields": [
                            {
                                "type": "vector",
                                "path": "embedding",
                                "numDimensions": DIMENSIONS,
                                "similarity": "cosine",
                            }
                        ]
                    },
                }
            )
        try:
            _await_queryable(collection, VECTOR_INDEX, wait_seconds)
            with guard("$vectorSearch"):
                found = list(
                    collection.aggregate(
                        [
                            {
                                "$vectorSearch": {
                                    "index": VECTOR_INDEX,
                                    "path": "embedding",
                                    "queryVector": list(vectors[0]),
                                    "numCandidates": VECTOR_COUNT,
                                    "limit": 5,
                                }
                            },
                            {"$project": {"_id": 1}},
                        ]
                    )
                )
        finally:
            _drop_search_index(collection, VECTOR_INDEX)
        expected = [index for index, _ in vector.nearest(list(vectors[0]), vectors, 5, "cosine")]
        _expect(bool(found) and found[0]["_id"] == 0, "the query vector was not ranked first")
        overlap = len({item["_id"] for item in found} & set(expected))
        return (
            f"$vectorSearch served by a vector index; top-1 exact, {overlap}/5 overlap with "
            "exact search; the index was then dropped"
        )

    return _run(Capability.VECTOR_INDEX, "atlas-vector-search", body)


# Report -----------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CapabilityReport:
    provider_id: str
    results: tuple[ProbeResult, ...]
    server: Mapping[str, object]

    def outcome(self, capability: Capability) -> str:
        statuses = [item.status for item in self.results if item.capability is capability]
        if not statuses:
            return "skipped"
        if "failed" in statuses:
            return "failed"
        return "verified" if "verified" in statuses else "skipped"

    def describe(self) -> dict[str, object]:
        registry = provider(self.provider_id)
        return {
            "provider": self.provider_id,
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
        }


def cleanup(store: MongoDocumentStore) -> list[str]:
    """Drop every probe collection (and with it any probe index); returns those dropped."""
    dropped: list[str] = []
    with guard("clean up probes"):
        existing = set(store.database.list_collection_names())
        for name in PROBE_COLLECTIONS:
            if name in existing:
                store.database.drop_collection(name)
                dropped.append(name)
    return dropped


def discover(
    store: MongoDocumentStore,
    *,
    provider_id: str,
    search: bool = False,
    wait_seconds: float = 300.0,
) -> CapabilityReport:
    """Run every probe; ``search`` adds the Atlas Search and Vector Search probes."""
    server = store.server_info()
    results: list[ProbeResult] = []
    try:
        results.append(probe_crud(store))
        results.append(probe_validation(store))
        results.append(probe_aggregation(store))
        results.append(probe_transactions(store))
        results.append(probe_change_streams(store))
        results.append(probe_text_index(store))
        results.append(probe_vector_storage(store))
        results.append(probe_exact_similarity(store))
        if search:
            results.append(probe_atlas_search(store, wait_seconds))
            results.append(probe_vector_search(store, wait_seconds))
    finally:
        cleanup(store)
    return CapabilityReport(provider_id, tuple(results), server)
