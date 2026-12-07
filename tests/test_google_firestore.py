"""Firestore adapter: limits, batches, contracts, ledger, queries and metadata (fakes only)."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest
from data_platform_core.tables import SourceTable
from gcp_fakes import ENVIRON, FakeFirestoreClient, FakeFirestoreModule, FakeTransport

from data_platform_connectors.document.publication import LEDGER, DocumentPlan, publish
from data_platform_connectors.google.errors import GcpError, GcpPolicyError
from data_platform_connectors.google.firestore import (
    CONTRACTS,
    MAX_DEPTH,
    DocumentRejectedError,
    FirestoreAdapter,
    PartialWriteError,
    document_id,
    document_size,
    estimated_storage,
    value_size,
)
from data_platform_connectors.google.settings import resolve_firestore

PARQUET = "0c70515b85fc1d1535afeeae452cc4f67bf649c73b93c942c63453b085e7d1a4"


def _adapter(
    client: FakeFirestoreClient | None = None,
    transport: FakeTransport | None = None,
    **overrides: str,
) -> tuple[FirestoreAdapter, FakeFirestoreClient]:
    fake = client or FakeFirestoreClient()
    adapter = FirestoreAdapter(
        resolve_firestore(environ={**ENVIRON, **overrides}),
        client_factory=lambda settings, adc: fake,
        module=FakeFirestoreModule(),
        transport=transport,
    )
    return adapter, fake


def _source() -> SourceTable:
    return SourceTable(
        dataset_id="example.episodes",
        name="example_episodes",
        columns=(("episode", "VARCHAR"), ("year", "SMALLINT"), ("observed", "DATE")),
        keys=("episode", "year"),
        catalog_sha256="a" * 64,
        parquet_sha256=PARQUET,
        rows=tuple((f"e{i}", 2000 + i, date(2000 + i, 1, 1)) for i in range(5)),
    )


def _documents(count: int) -> list[dict[str, object]]:
    return [{"_id": f'["k{i}"]', "n": i, "name": f"doc {i}"} for i in range(count)]


# Identifiers and sizes ------------------------------------------------------------------


def test_document_ids_are_deterministic_hashes_of_the_key() -> None:
    assert document_id('["PRT",2020]') == document_id('["PRT",2020]')
    assert len(document_id('["PRT",2020]')) == 64
    assert document_id('["PRT",2020]') != document_id('["PRT",2021]')
    assert "/" not in document_id('["a/b"]')


def test_storage_sizes_follow_the_documented_rules() -> None:
    # name: "c" (2) + "id" (3) + 16; field "a" (2) + "x" (2); document overhead 32.
    assert document_size("c", "id", {"a": "x"}) == 21 + 4 + 32
    assert value_size({"k": [1, 2.0, None, True]}) == 2 + 8 + 8 + 1 + 1
    documents = _documents(2)
    plain = sum(document_size("c", document_id(d["_id"]), d) for d in documents)
    assert estimated_storage("c", documents) > plain  # Index entries are counted too.


@pytest.mark.parametrize(
    ("value", "message"),
    [
        (1 << 63, "64 bits"),
        (float("nan"), "Non-finite"),
        (object(), "Unsupported"),
    ],
)
def test_values_firestore_cannot_hold_are_rejected(value: object, message: str) -> None:
    with pytest.raises(DocumentRejectedError, match=message):
        value_size(value)


def test_nesting_is_bounded() -> None:
    nested: Any = 1
    for _ in range(MAX_DEPTH + 1):
        nested = {"x": nested}
    with pytest.raises(DocumentRejectedError, match="nest"):
        value_size(nested)


def test_documents_are_checked_before_any_write() -> None:
    adapter, client = _adapter()
    with pytest.raises(DocumentRejectedError, match="_id"):
        adapter.upsert("c", [{"n": 1}], 10)
    with pytest.raises(DocumentRejectedError, match="reserved"):
        adapter.upsert("c", [{"_id": "x", "__name__": 1}], 10)
    with pytest.raises(DocumentRejectedError, match="1 MiB"):
        adapter.upsert("c", [*_documents(1), {"_id": "big", "blob": "x" * 1_048_576}], 10)
    assert client.commits == 0 and client.store == {}


# Writes ---------------------------------------------------------------------------------


def test_upsert_commits_bounded_batches_idempotently() -> None:
    adapter, client = _adapter()
    assert adapter.upsert("c", _documents(5), 2) == 5
    assert client.commits == 3
    snapshot = {key: dict(value) for key, value in client.store["c"].items()}
    assert adapter.upsert("c", _documents(5), 500) == 5  # A replay converges.
    assert client.store["c"] == snapshot and len(snapshot) == 5
    for bad in (0, 501):
        with pytest.raises(ValueError):
            adapter.upsert("c", _documents(1), bad)


def test_a_failed_batch_reports_what_was_committed() -> None:
    adapter, client = _adapter()
    client.fail_commit_at = 2
    with pytest.raises(PartialWriteError) as error:
        adapter.upsert("c", _documents(5), 2)
    assert (error.value.written, error.value.total) == (2, 5)
    assert error.value.status == 503 and "replay to converge" in str(error.value)
    assert len(client.store["c"]) == 2  # The failed batch committed nothing.
    client.fail_commit_at = None
    assert adapter.upsert("c", _documents(5), 2) == 5 and len(client.store["c"]) == 5


def test_contracts_are_recorded_once_and_compared() -> None:
    adapter, client = _adapter()
    schema = {"bsonType": "object", "required": ["_id"]}
    adapter.ensure_collection("c", schema)
    adapter.ensure_collection("c", dict(schema))  # Identical: nothing to do.
    assert adapter.validator("c") == schema
    assert client.store[CONTRACTS]["c"]["enforced_by"] == "data-platform-lab"
    with pytest.raises(DocumentRejectedError, match="differs"):
        adapter.ensure_collection("c", {"bsonType": "object"})
    assert adapter.validator("missing") is None


def test_the_ledger_records_acceptance_exactly_once() -> None:
    adapter, _ = _adapter()
    adapter.ledger_insert({"_id": "dataset@sha", "content_sha256": "c"})
    assert adapter.ledger_get("dataset@sha") == {"_id": "dataset@sha", "content_sha256": "c"}
    with pytest.raises(GcpError) as error:
        adapter.ledger_insert({"_id": "dataset@sha", "content_sha256": "other"})
    assert error.value.status == 409 and error.value.category == "already exists"
    assert adapter.ledger() == [{"_id": "dataset@sha", "content_sha256": "c"}]


def test_publication_is_verified_against_the_recorded_contract() -> None:
    plan = DocumentPlan.build(_source())
    adapter, client = _adapter()
    receipt = publish(plan, adapter, adapter, batch_size=2)
    assert receipt.status == "published" and receipt.written == 5
    assert receipt.gates == {
        "contract": "passed",  # Never "validator": Firestore enforces no schema itself.
        "count": "passed",
        "content-sha256": "passed",
        "ledger": "passed",
    }
    assert set(client.store) == {plan.collection, CONTRACTS, LEDGER}
    again = publish(plan, adapter, adapter)
    assert again.status == "reused" and again.written == 0


def test_read_back_rejects_a_document_whose_id_does_not_match() -> None:
    adapter, client = _adapter()
    client.store["c"] = {"not-the-hash": {"_id": '["k0"]', "n": 0}}
    with pytest.raises(DocumentRejectedError, match="does not match"):
        adapter.read_all("c", 10)


# Reads ----------------------------------------------------------------------------------


def test_counts_accept_integral_floats_only() -> None:
    adapter, _ = _adapter()
    adapter.upsert("c", _documents(3), 10)
    assert adapter.count("c") == 3 and adapter.count("empty") == 0
    adapter.aggregate = lambda *args, **kwargs: 2.5  # type: ignore[method-assign]
    with pytest.raises(GcpError, match="non-negative integer"):
        adapter.count("c")


def test_filtered_ordered_pages() -> None:
    adapter, _ = _adapter()
    adapter.upsert("c", _documents(5), 10)
    first = adapter.query("c", filters=[("n", ">=", 1)], order_by="n", limit=2)
    assert [data["n"] for _, data in first.documents] == [1, 2]
    assert first.next_after is not None
    second = adapter.query(
        "c", filters=[("n", ">=", 1)], order_by="n", limit=2, after=first.next_after
    )
    assert [data["n"] for _, data in second.documents] == [3, 4]
    last = adapter.query(
        "c", filters=[("n", ">=", 1)], order_by="n", limit=2, after=second.next_after
    )
    assert last.documents == () and last.next_after is None
    descending = adapter.query("c", order_by="n", descending=True, limit=1)
    assert descending.describe()["documents"] == [
        {"id": document_id('["k4"]'), "data": {"_id": '["k4"]', "n": 4, "name": "doc 4"}}
    ]


def test_query_bounds_and_operators_are_checked() -> None:
    adapter, _ = _adapter()
    with pytest.raises(ValueError, match="operator"):
        adapter.query("c", filters=[("n", "LIKE", 1)])
    for limit in (0, 1001):
        with pytest.raises(ValueError, match="limit"):
            adapter.query("c", limit=limit)
    with pytest.raises(GcpPolicyError, match="cursor"):
        adapter.query("c", after="nothing")


def test_aggregations() -> None:
    adapter, _ = _adapter()
    adapter.upsert("c", _documents(4), 10)
    assert adapter.aggregate("c", "sum", "n") == 6.0
    assert adapter.aggregate("c", "avg", "n", filters=[("n", ">", 1)]) == 2.5
    with pytest.raises(ValueError, match="needs a field"):
        adapter.aggregate("c", "sum")
    with pytest.raises(ValueError, match="Unsupported"):
        adapter.aggregate("c", "max", "n")


def test_transactions_read_modify_write() -> None:
    adapter, client = _adapter()
    assert adapter.increment_in_transaction("probes", "counter", "value") == 1
    assert adapter.increment_in_transaction("probes", "counter", "value") == 2
    assert client.store["probes"]["counter"] == {"value": 2}
    adapter.delete("probes", "counter")
    assert adapter.get("probes", "counter") is None


def test_health_costs_one_bounded_read() -> None:
    adapter, client = _adapter()
    report = adapter.health()
    assert report["documents_read"] == 0 and client.reads == 1
    adapter.upsert("c", _documents(1), 10)
    assert adapter.collection_names() == ["c"]
    with adapter:
        pass
    assert client.closed


# Database metadata ----------------------------------------------------------------------


def test_database_metadata_is_checked() -> None:
    adapter, _ = _adapter(transport=FakeTransport())
    report = adapter.database()
    assert report["type"] == "FIRESTORE_NATIVE" and report["location"] == "nam5"
    assert report["warnings"] == []


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"type": "DATASTORE_MODE"}, "Native mode"),
        ({"locationId": "nam7"}, "ambiguous target"),
    ],
)
def test_database_mismatches_are_refused(change: dict[str, object], message: str) -> None:
    transport = FakeTransport()
    transport.database.update(change)
    adapter, _ = _adapter(transport=transport)
    with pytest.raises(GcpPolicyError, match=message):
        adapter.database()


def test_paid_recovery_is_flagged_and_a_transport_is_required() -> None:
    transport = FakeTransport()
    transport.database["pointInTimeRecoveryEnablement"] = "POINT_IN_TIME_RECOVERY_ENABLED"
    adapter, _ = _adapter(transport=transport)
    warnings = adapter.database()["warnings"]
    assert isinstance(warnings, list) and "paid feature" in warnings[0]
    assert transport.requests[-1].endswith("/databases/(default)")
    adapter, _ = _adapter()
    with pytest.raises(GcpError, match="no authorised transport"):
        adapter.database()
