"""Document contracts and store-independent publication: idempotent, verified, ledgered."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime

import pytest
from data_platform_core.documents.contracts import DocumentContract
from data_platform_core.tables import PublicationError, SourceTable

from data_platform_connectors.document.publication import (
    LEDGER,
    Document,
    DocumentPlan,
    publish,
    verify,
)

CATALOG = "a" * 64
PARQUET = "0c70515b85fc1d1535afeeae452cc4f67bf649c73b93c942c63453b085e7d1a4"
COLUMNS = (
    ("country_iso3", "VARCHAR"),
    ("year", "SMALLINT"),
    ("gdp", "DOUBLE"),
    ("observed", "DATE"),
    ("recession", "BOOLEAN"),
)
ROWS: tuple[tuple[object, ...], ...] = (
    ("PRT", 2020, 1.5, date(2020, 12, 31), True),
    ("PRT", 2021, None, date(2021, 12, 31), False),
    ("ESP", 2020, -0.25, None, None),
)


def _source(rows: tuple[tuple[object, ...], ...] = ROWS) -> SourceTable:
    return SourceTable(
        dataset_id="gdp-resilience.country_economy_year",
        name="country_economy_year",
        columns=COLUMNS,
        keys=("country_iso3", "year"),
        catalog_sha256=CATALOG,
        parquet_sha256=PARQUET,
        rows=rows,
    )


class MemorySink:
    """A document store held in memory; one instance is shared by writer and reader."""

    def __init__(self) -> None:
        self.collections: dict[str, dict[str, Document]] = {}
        self.validators: dict[str, dict[str, object]] = {}
        self.ledger: dict[str, Document] = {}
        self.upserts = 0
        self.corrupt = False

    def collection_exists(self, name: str) -> bool:
        return name in self.collections

    def ensure_collection(self, name: str, schema: Mapping[str, object]) -> None:
        self.collections.setdefault(name, {})
        self.validators.setdefault(name, dict(schema))

    def validator(self, name: str) -> Mapping[str, object] | None:
        return self.validators.get(name)

    def upsert(self, name: str, documents: Sequence[Document], batch_size: int) -> int:
        for document in documents:
            self.collections[name][str(document["_id"])] = dict(document)
            self.upserts += 1
        return len(documents)

    def count(self, name: str) -> int:
        return len(self.collections.get(name, {}))

    def read_all(self, name: str, limit: int) -> list[Document]:
        documents = [dict(item) for item in self.collections[name].values()][:limit]
        if self.corrupt and documents:
            documents[0]["gdp"] = 99.0
        return documents

    def ledger_get(self, identifier: str) -> Document | None:
        return self.ledger.get(identifier)

    def ledger_insert(self, entry: Document) -> None:
        self.ledger[str(entry["_id"])] = dict(entry)


def _clock() -> str:
    return "2026-12-06T00:00:00+00:00"


def test_contract_schema_is_strict_and_keys_are_required() -> None:
    schema = DocumentContract.from_source(_source()).json_schema()
    assert schema["additionalProperties"] is False
    assert schema["required"] == ["_id", "country_iso3", "year", "gdp", "observed", "recession"]
    properties = schema["properties"]
    assert isinstance(properties, dict)
    assert properties["_id"] == {"bsonType": "string"}
    assert properties["country_iso3"] == {"bsonType": "string"}
    assert properties["year"] == {"bsonType": "int"}
    assert properties["gdp"] == {"bsonType": ["double", "null"]}
    assert properties["observed"] == {"bsonType": ["date", "null"]}


def test_documents_round_trip_to_rows() -> None:
    contract = DocumentContract.from_source(_source())
    document = contract.to_document(ROWS[0])
    assert document["_id"] == '["PRT",2020]'
    assert json.loads(str(document["_id"])) == ["PRT", 2020]
    assert document["observed"] == datetime(2020, 12, 31, tzinfo=UTC)
    stored = {**document, "observed": datetime(2020, 12, 31)}  # drivers return naive UTC
    assert contract.to_row(stored) == ROWS[0]


@pytest.mark.parametrize(
    "row",
    [
        (None, 2020, 1.0, None, None),
        ("PRT", True, 1.0, None, None),
        ("PRT", 2020, "1.0", None, None),
        ("PRT", 2020, 1.0, "2020-01-01", None),
        ("PRT", 2020),
    ],
)
def test_rows_that_break_the_contract_are_refused(row: tuple[object, ...]) -> None:
    with pytest.raises(PublicationError):
        DocumentContract.from_source(_source()).to_document(row)


def test_reserved_and_unmapped_columns_are_refused() -> None:
    reserved = SourceTable(
        "gdp-resilience.x", "x", (("_id", "VARCHAR"),), ("_id",), CATALOG, PARQUET, ()
    )
    with pytest.raises(PublicationError, match="cannot be a document field"):
        DocumentContract.from_source(reserved)
    unmapped = SourceTable(
        "gdp-resilience.x", "x", (("k", "INTERVAL"),), ("k",), CATALOG, PARQUET, ()
    )
    with pytest.raises(PublicationError, match="No document mapping"):
        DocumentContract.from_source(unmapped)


def test_read_back_documents_must_match_the_contract() -> None:
    contract = DocumentContract.from_source(_source())
    document = contract.to_document(ROWS[0])
    with pytest.raises(PublicationError, match="outside its contract"):
        contract.to_row({**document, "extra": 1})
    with pytest.raises(PublicationError, match="lacks field"):
        contract.to_row({key: value for key, value in document.items() if key != "gdp"})
    with pytest.raises(PublicationError, match="_id does not match"):
        contract.to_row({**document, "_id": '["ESP",2020]'})


def test_plan_names_and_duplicate_keys() -> None:
    plan = DocumentPlan.build(_source())
    assert plan.collection == "country_economy_year__0c70515b85fc"
    assert plan.ledger_id == f"gdp-resilience.country_economy_year@{PARQUET}"
    assert plan.describe()["documents"] == 3
    with pytest.raises(PublicationError, match="duplicate keys"):
        DocumentPlan.build(_source((*ROWS, ROWS[0])))


def test_publish_then_replay_reuses_the_accepted_collection() -> None:
    sink = MemorySink()
    plan = DocumentPlan.build(_source())
    receipt = publish(plan, sink, sink, batch_size=2, clock=_clock)
    assert receipt.status == "published" and receipt.written == 3
    assert receipt.gates == {
        "validator": "passed",
        "count": "passed",
        "content-sha256": "passed",
        "ledger": "passed",
    }
    entry = sink.ledger[plan.ledger_id]
    assert entry["content_sha256"] == plan.content_sha256
    assert entry["collection"] == plan.collection and entry["documents"] == 3
    replay = publish(plan, sink, sink, clock=_clock)
    assert replay.status == "reused" and replay.written == 0 and sink.upserts == 3
    assert "example_id" not in replay.describe()
    assert LEDGER == "dpl_publications"


def test_a_partial_earlier_run_converges() -> None:
    sink = MemorySink()
    plan = DocumentPlan.build(_source())
    sink.ensure_collection(plan.collection, plan.contract.json_schema())
    sink.upsert(plan.collection, plan.documents[:1], 1)
    receipt = publish(plan, sink, sink, clock=_clock)
    assert receipt.status == "published" and sink.count(plan.collection) == 3


def test_foreign_documents_are_refused_not_cleaned() -> None:
    sink = MemorySink()
    plan = DocumentPlan.build(_source())
    sink.ensure_collection(plan.collection, plan.contract.json_schema())
    sink.collections[plan.collection].update(
        {f"x{index}": {"_id": f"x{index}"} for index in range(4)}
    )
    with pytest.raises(PublicationError, match="not cleaned"):
        publish(plan, sink, sink, clock=_clock)
    assert len(sink.collections[plan.collection]) == 4
    assert plan.ledger_id not in sink.ledger


def test_verification_failures_record_nothing() -> None:
    sink = MemorySink()
    plan = DocumentPlan.build(_source())
    sink.corrupt = True
    with pytest.raises(PublicationError, match="Content"):
        publish(plan, sink, sink, clock=_clock)
    assert plan.ledger_id not in sink.ledger
    sink.corrupt = False
    sink.validators[plan.collection] = {"bsonType": "object"}
    with pytest.raises(PublicationError, match="validator"):
        verify(plan, sink)


def test_a_ledger_for_different_content_is_refused() -> None:
    sink = MemorySink()
    plan = DocumentPlan.build(_source())
    sink.ledger[plan.ledger_id] = {"_id": plan.ledger_id, "content_sha256": "0" * 64}
    with pytest.raises(PublicationError, match="different content"):
        publish(plan, sink, sink, clock=_clock)
