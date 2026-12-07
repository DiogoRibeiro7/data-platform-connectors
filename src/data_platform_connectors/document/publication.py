"""Publish one pinned table to a document store, idempotently, with a verified receipt.

* **Content-addressed collection.** ``<name>__<parquet sha256[:12]>``, created with the
  contract's ``$jsonSchema`` validator. A new vintage is a new collection.
* **Idempotent writes.** Documents are upserted by their key-derived ``_id``, so a replay
  or a resumed partial run converges on the same collection. Nothing is deleted: a
  collection holding documents outside the source is refused, not cleaned.
* **Acceptance.** A fresh session verifies the validator, the document count and a
  canonical SHA-256 of every document read back. Only then is the publication recorded in
  ``dpl_publications`` (``_id = <dataset>@<parquet sha256>``); a replay of accepted content
  re-verifies and reports ``reused``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from data_platform_core.documents.contracts import DocumentContract
from data_platform_core.tables import PublicationError, SourceTable, canonical_sha256

LEDGER = "dpl_publications"
Document = dict[str, object]


class DocumentSink(Protocol):
    """Operations a document store offers to publication and verification.

    A sink may declare ``schema_enforcement``: ``"server"`` (the default, e.g. a MongoDB
    ``$jsonSchema`` validator the server enforces) or ``"client"`` (e.g. Firestore, where the
    platform records the contract and checks every document itself). The acceptance gate is
    named ``validator`` or ``contract`` accordingly, so a report never claims server-side
    enforcement that does not exist.
    """

    def collection_exists(self, name: str) -> bool: ...

    def ensure_collection(self, name: str, schema: Mapping[str, object]) -> None: ...

    def validator(self, name: str) -> Mapping[str, object] | None: ...

    def upsert(self, name: str, documents: Sequence[Document], batch_size: int) -> int: ...

    def count(self, name: str) -> int: ...

    def read_all(self, name: str, limit: int) -> list[Document]: ...

    def ledger_get(self, identifier: str) -> Document | None: ...

    def ledger_insert(self, entry: Document) -> None: ...


@dataclass(frozen=True, slots=True)
class DocumentPlan:
    """What a publication writes; built without a connection."""

    source: SourceTable
    contract: DocumentContract
    documents: tuple[Document, ...]
    content_sha256: str

    @classmethod
    def build(cls, source: SourceTable) -> DocumentPlan:
        source.check_keys()
        contract = DocumentContract.from_source(source)
        documents = tuple(contract.to_document(row) for row in source.rows)
        if len({document["_id"] for document in documents}) != len(documents):
            raise PublicationError("Document identifiers are not unique.")
        return cls(source, contract, documents, canonical_sha256(source.column_names, source.rows))

    @property
    def collection(self) -> str:
        return f"{self.source.name}__{self.source.parquet_sha256[:12]}"

    @property
    def ledger_id(self) -> str:
        return f"{self.source.dataset_id}@{self.source.parquet_sha256}"

    def describe(self) -> dict[str, object]:
        return {
            "dataset_id": self.source.dataset_id,
            "catalog_sha256": self.source.catalog_sha256,
            "parquet_sha256": self.source.parquet_sha256,
            "content_sha256": self.content_sha256,
            "documents": len(self.documents),
            "collection": self.collection,
            "key": list(self.source.keys),
            "contract_version": self.contract.version,
            "example_id": self.documents[0]["_id"] if self.documents else None,
        }


@dataclass(frozen=True, slots=True)
class DocumentReceipt:
    status: str
    plan: DocumentPlan
    written: int
    gates: dict[str, str]
    started_at: str
    finished_at: str

    def describe(self) -> dict[str, object]:
        return {
            "status": self.status,
            **{key: value for key, value in self.plan.describe().items() if key != "example_id"},
            "written": self.written,
            "gates": dict(self.gates),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def verify(plan: DocumentPlan, reader: DocumentSink) -> dict[str, str]:
    """Acceptance gates, run in a session separate from the writer's."""
    gates: dict[str, str] = {}
    server_enforced = getattr(reader, "schema_enforcement", "server") == "server"
    gate = "validator" if server_enforced else "contract"
    if dict(reader.validator(plan.collection) or {}) != plan.contract.json_schema():
        recorded = "validator" if server_enforced else "recorded contract"
        raise PublicationError(f"The {recorded} of {plan.collection} differs from the contract.")
    gates[gate] = "passed"
    count = reader.count(plan.collection)
    if count != len(plan.documents):
        raise PublicationError(f"{plan.collection} holds {count} documents, not the source's.")
    gates["count"] = "passed"
    documents = reader.read_all(plan.collection, len(plan.documents) + 1)
    rows = [plan.contract.to_row(document) for document in documents]
    if canonical_sha256(plan.source.column_names, rows) != plan.content_sha256:
        raise PublicationError(f"Content of {plan.collection} differs from the source.")
    gates["content-sha256"] = "passed"
    return gates


def publish(
    plan: DocumentPlan,
    writer: DocumentSink,
    reader: DocumentSink,
    *,
    batch_size: int = 500,
    clock: Callable[[], str] = _now,
    annotations: Mapping[str, object] | None = None,
) -> DocumentReceipt:
    """Upsert, verify through ``reader``, then record acceptance (or reuse an accepted one).

    ``annotations`` adds store-specific facts to the ledger entry (for example Firestore's
    estimated storage); they never replace the entry's own fields.
    """
    started = clock()
    existing = writer.ledger_get(plan.ledger_id)
    if existing is not None:
        if (
            existing.get("content_sha256") != plan.content_sha256
            or existing.get("collection") != plan.collection
        ):
            raise PublicationError("The ledger records different content for this Parquet pin.")
        return DocumentReceipt("reused", plan, 0, verify(plan, reader), started, clock())
    writer.ensure_collection(plan.collection, plan.contract.json_schema())
    if writer.count(plan.collection) > len(plan.documents):
        raise PublicationError(
            f"{plan.collection} holds documents outside the source; it is not cleaned "
            "automatically."
        )
    written = writer.upsert(plan.collection, plan.documents, batch_size)
    gates = verify(plan, reader)
    entry: Document = {
        "_id": plan.ledger_id,
        "dataset_id": plan.source.dataset_id,
        "catalog_sha256": plan.source.catalog_sha256,
        "parquet_sha256": plan.source.parquet_sha256,
        "content_sha256": plan.content_sha256,
        "collection": plan.collection,
        "documents": len(plan.documents),
        "contract_version": plan.contract.version,
        "accepted_at": clock(),
    }
    entry = {**dict(annotations or {}), **entry}
    writer.ledger_insert(entry)
    seen = reader.ledger_get(plan.ledger_id)
    if seen is None or seen.get("content_sha256") != plan.content_sha256:
        raise PublicationError("The verifying session cannot see the recorded acceptance.")
    gates["ledger"] = "passed"
    return DocumentReceipt("published", plan, written, gates, started, clock())
