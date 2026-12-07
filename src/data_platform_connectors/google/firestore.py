"""Firestore (Native mode) document adapter implementing the platform's ``DocumentSink``.

Uses the official ``google-cloud-firestore`` client, imported on first use (``poetry install
--extras firestore``); tests inject a client. Credentials come from ADC. Server-side
clients authenticate through IAM, so Firestore Security Rules do not restrict them: access
is bounded by the service account's roles instead.

Firestore is not MongoDB. The differences this adapter makes explicit:

* **No server-side schema.** Firestore Native has no collection validator for server clients.
  The contract (the same JSON Schema the MongoDB path enforces) is stored in
  ``dpl_contracts/<collection>`` and enforced *by the platform*: documents are type-checked
  before every write and re-checked field by field on read-back (``schema_enforcement`` is
  ``client``). Publication gates report ``contract``, never ``validator``.
* **Document IDs.** The key-derived ``_id`` (a JSON array such as ``["PRT",2020]``) may hold
  characters Firestore forbids in IDs, so the document ID is its SHA-256 (hex). The ``_id``
  field is stored too, and a read-back whose ID does not match its ``_id`` is rejected.
* **Atomicity.** Each batch (at most 500 writes, a platform bound) commits atomically; a
  publication as a whole does not. A failed batch raises :class:`PartialWriteError` with
  the number of documents already committed, and a replay converges because every write
  is an idempotent ``set`` of the same document under the same ID.
* **Costs.** Every document read, write and delete counts against the free daily quota; an
  aggregation (``count``) costs one read per batch of up to 1,000 index entries. Reads are
  therefore always bounded (``limit``), and no real-time listeners are opened.
"""

from __future__ import annotations

import hashlib
import json
import math
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from importlib import import_module
from typing import Any
from urllib.parse import quote as url_quote

from data_platform_connectors.document.publication import LEDGER, Document
from data_platform_connectors.google.auth import AdcCredentials, Transport
from data_platform_connectors.google.errors import GcpError, GcpPolicyError, guard
from data_platform_connectors.google.project import get_json
from data_platform_connectors.google.settings import FirestoreSettings

CONTRACTS = "dpl_contracts"
MAX_BATCH = 500  # Platform bound per atomic batch (well inside the 10 MiB request limit).
MAX_READ = 1_000
MAX_DOCUMENT_BYTES = 1_048_576  # 1 MiB, Firestore's maximum document size.
MAX_DEPTH = 20  # Maximum depth of nested maps and arrays.
_INT64 = (-(1 << 63), (1 << 63) - 1)
DATABASE_URL = "https://firestore.googleapis.com/v1/projects/{project}/databases/{database}"
OPERATORS = frozenset(
    {"==", "!=", "<", "<=", ">", ">=", "in", "not-in", "array-contains", "array-contains-any"}
)
AGGREGATIONS = frozenset({"count", "sum", "avg"})

ClientFactory = Callable[[FirestoreSettings, AdcCredentials | None], Any]


class PartialWriteError(GcpError):
    """A batch failed after earlier batches committed; a replay converges idempotently."""

    def __init__(self, written: int, total: int, cause: GcpError) -> None:
        super().__init__(
            "batch write",
            f"{cause.category}; {written} of {total} documents were committed before the "
            "failure (each batch is atomic, the publication is not; replay to converge)",
            status=cause.status,
            reason=cause.reason,
        )
        self.written = written
        self.total = total


class DocumentRejectedError(GcpPolicyError):
    """A document breaks a Firestore limit or the platform's document rules."""


def _module() -> Any:
    try:
        return import_module("google.cloud.firestore")
    except ImportError:
        raise GcpError(
            "connect", "google-cloud-firestore is not installed (poetry install --extras firestore)"
        ) from None


def default_client(settings: FirestoreSettings, adc: AdcCredentials | None) -> Any:
    module = _module()
    return module.Client(
        project=settings.project.project_id,
        database=settings.database,
        credentials=None if adc is None else adc.credentials,
    )


def document_id(identifier: object) -> str:
    """The Firestore document ID for a key-derived ``_id``: its SHA-256 in hex."""
    return hashlib.sha256(str(identifier).encode("utf-8")).hexdigest()


def _string_size(value: str) -> int:
    return len(value.encode("utf-8")) + 1


def value_size(value: object, depth: int = 0) -> int:
    """Firestore's storage size of one value (documented size rules)."""
    if depth > MAX_DEPTH:
        raise DocumentRejectedError(f"Values may nest at most {MAX_DEPTH} levels deep.")
    if value is None or isinstance(value, bool):
        return 1
    if isinstance(value, int):
        if not _INT64[0] <= value <= _INT64[1]:
            raise DocumentRejectedError("Integers must fit in 64 bits.")
        return 8
    if isinstance(value, float):
        if not math.isfinite(value):
            raise DocumentRejectedError("Non-finite numbers are not published.")
        return 8
    if isinstance(value, datetime | date):
        return 8
    if isinstance(value, str):
        return _string_size(value)
    if isinstance(value, bytes):
        return len(value)
    if isinstance(value, Mapping):
        return sum(
            _string_size(str(key)) + value_size(item, depth + 1) for key, item in value.items()
        )
    if isinstance(value, Sequence):
        return sum(value_size(item, depth + 1) for item in value)
    raise DocumentRejectedError(f"Unsupported Firestore value type {type(value).__name__}.")


def name_size(collection: str, identifier: str) -> int:
    """Storage size of a root-level document name: its path segments plus 16 bytes."""
    return _string_size(collection) + _string_size(identifier) + 16


def document_size(collection: str, identifier: str, data: Mapping[str, object]) -> int:
    """Storage size of a document: name, fields and 32 bytes of overhead."""
    for key in data:
        if key.startswith("__") and key.endswith("__"):
            raise DocumentRejectedError("Field names matching __*__ are reserved by Firestore.")
    fields = sum(_string_size(key) + value_size(item) for key, item in data.items())
    return name_size(collection, identifier) + fields + 32


def estimated_storage(collection: str, documents: Sequence[Document]) -> int:
    """Estimated bytes for documents plus their automatic single-field index entries.

    Firestore keeps an ascending and a descending index entry per field by default; an
    entry holds the document name, the field value and 32 bytes of overhead (plus the
    collection ID). An estimate: exemptions or composite indexes change the true figure.
    """
    total = 0
    for document in documents:
        identifier = document_id(document["_id"])
        total += document_size(collection, identifier, document)
        doc_name = name_size(collection, identifier)
        for key, item in document.items():
            entry = doc_name + _string_size(collection) + _string_size(key) + value_size(item)
            total += 2 * (entry + 32)
    return total


def _jsonable(value: object) -> object:
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.hex()
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_jsonable(item) for item in value]
    return value


@dataclass(frozen=True, slots=True)
class Page:
    """One bounded page of a query, with the cursor for the next page."""

    documents: tuple[tuple[str, dict[str, object]], ...]
    next_after: str | None

    def describe(self) -> dict[str, object]:
        return {
            "documents": [
                {"id": identifier, "data": _jsonable(data)} for identifier, data in self.documents
            ],
            "returned": len(self.documents),
            "next_after": self.next_after,
        }


class FirestoreAdapter:
    """One Firestore database through one client; implements ``DocumentSink``."""

    schema_enforcement = "client"

    def __init__(
        self,
        settings: FirestoreSettings,
        *,
        adc: AdcCredentials | None = None,
        client_factory: ClientFactory = default_client,
        module: Any | None = None,
        transport: Transport | None = None,
    ) -> None:
        self._settings = settings
        self._adc = adc
        self._factory = client_factory
        self._module = module
        self._transport = transport
        self._client: Any = None

    @property
    def settings(self) -> FirestoreSettings:
        return self._settings

    @property
    def module(self) -> Any:
        if self._module is None:
            self._module = _module()
        return self._module

    @property
    def client(self) -> Any:
        if self._client is None:
            with guard("connect to Firestore"):
                self._client = self._factory(self._settings, self._adc)
        return self._client

    def close(self) -> None:
        if self._client is not None:
            close = getattr(self._client, "close", None)
            if callable(close):
                with guard("close Firestore client"):
                    close()
            self._client = None

    def __enter__(self) -> FirestoreAdapter:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # Database -----------------------------------------------------------------------

    def database(self) -> dict[str, object]:
        """The database's metadata (Firestore Admin API); a mismatch is refused."""
        if self._transport is None:
            raise GcpError("read database", "no authorised transport was provided")
        project = self._settings.project.project_id
        url = DATABASE_URL.format(
            project=url_quote(project, safe=""),
            database=url_quote(self._settings.database, safe="()"),
        )
        body = get_json(self._transport, "read database", url)
        if body.get("type") != "FIRESTORE_NATIVE":
            raise GcpPolicyError("The database is not in Firestore Native mode.")
        if body.get("locationId") != self._settings.location:
            raise GcpPolicyError(
                "The database's actual location differs from FIRESTORE_LOCATION; refusing an "
                "ambiguous target."
            )
        pitr = body.get("pointInTimeRecoveryEnablement")
        warnings = []
        if pitr == "POINT_IN_TIME_RECOVERY_ENABLED":
            warnings.append("point-in-time recovery is enabled (a paid feature); disable it")
        return {
            "database": self._settings.database,
            "location": body.get("locationId"),
            "type": body.get("type"),
            "edition": body.get("databaseEdition"),
            "free_tier": body.get("freeTier"),
            "delete_protection": body.get("deleteProtectionState"),
            "point_in_time_recovery": pitr,
            "warnings": warnings,
        }

    def health(self) -> dict[str, object]:
        """One bounded read (at most one document) through the real client, timed."""
        started = time.perf_counter()
        with guard("health read"):
            found = list(self.client.collection(LEDGER).limit(1).get())
        return {
            "status": "healthy",
            "round_trip_ms": round((time.perf_counter() - started) * 1000, 1),
            "documents_read": len(found),
            "read_cost_note": "a query that returns nothing is still billed one read",
        }

    def collection_names(self) -> list[str]:
        with guard("list collections"):
            return sorted(item.id for item in self.client.collections())

    # Reads --------------------------------------------------------------------------

    def get(self, collection: str, identifier: str) -> dict[str, object] | None:
        with guard("read document"):
            snapshot = self.client.collection(collection).document(identifier).get()
        return dict(snapshot.to_dict() or {}) if snapshot.exists else None

    def _filtered(self, collection: str, filters: Sequence[tuple[str, str, object]]) -> Any:
        query: Any = self.client.collection(collection)
        for field_path, operator, value in filters:
            if operator not in OPERATORS:
                raise ValueError(f"Unsupported Firestore operator {operator!r}.")
            query = query.where(filter=self.module.FieldFilter(field_path, operator, value))
        return query

    def query(
        self,
        collection: str,
        *,
        filters: Sequence[tuple[str, str, object]] = (),
        order_by: str | None = None,
        descending: bool = False,
        limit: int = 100,
        after: str | None = None,
    ) -> Page:
        """A filtered, ordered, bounded page; ``after`` is the last document ID of a page."""
        if not 1 <= limit <= MAX_READ:
            raise ValueError(f"limit must be from 1 to {MAX_READ}.")
        query = self._filtered(collection, filters)
        if order_by is not None:
            direction = self.module.Query.DESCENDING if descending else self.module.Query.ASCENDING
            query = query.order_by(order_by, direction=direction)
        if after is not None:
            with guard("read cursor"):
                cursor = self.client.collection(collection).document(after).get()
            if not cursor.exists:
                raise GcpPolicyError("The pagination cursor names no document.")
            query = query.start_after(cursor)
        with guard("query"):
            snapshots = list(query.limit(limit).get())
        documents = tuple((item.id, dict(item.to_dict() or {})) for item in snapshots)
        next_after = documents[-1][0] if len(documents) == limit else None
        return Page(documents, next_after)

    def aggregate(
        self,
        collection: str,
        operation: str,
        field_path: str | None = None,
        *,
        filters: Sequence[tuple[str, str, object]] = (),
    ) -> object:
        """``count``, ``sum`` or ``avg`` computed by Firestore (no documents transferred)."""
        if operation not in AGGREGATIONS:
            raise ValueError(f"Unsupported aggregation {operation!r}.")
        if operation != "count" and not field_path:
            raise ValueError(f"{operation} needs a field.")
        query = self._filtered(collection, filters)
        with guard(f"{operation} aggregation"):
            if operation == "count":
                aggregation = query.count(alias="value")
            elif operation == "sum":
                aggregation = query.sum(field_path, alias="value")
            else:
                aggregation = query.avg(field_path, alias="value")
            results = aggregation.get()
        return results[0][0].value

    # DocumentSink -------------------------------------------------------------------

    def collection_exists(self, name: str) -> bool:
        with guard("check collection"):
            return bool(list(self.client.collection(name).limit(1).get()))

    def validator(self, name: str) -> Mapping[str, object] | None:
        """The stored contract (enforced by the platform, not by Firestore)."""
        stored = self.get(CONTRACTS, name)
        if stored is None:
            return None
        schema = json.loads(str(stored.get("schema_json", "null")))
        return dict(schema) if isinstance(schema, Mapping) else None

    def ensure_collection(self, name: str, schema: Mapping[str, object]) -> None:
        """Record the collection's contract, or confirm an identical one is recorded."""
        existing = self.validator(name)
        if existing is not None:
            if dict(existing) != dict(schema):
                raise DocumentRejectedError("The recorded contract of this collection differs.")
            return
        text = json.dumps(schema, sort_keys=True, separators=(",", ":"))
        with guard("record contract"):
            self.client.collection(CONTRACTS).document(name).create(
                {"collection": name, "schema_json": text, "enforced_by": "data-platform-lab"}
            )

    def check_document(self, collection: str, document: Document) -> str:
        """Validate one document against Firestore's limits; returns its document ID."""
        if "_id" not in document:
            raise DocumentRejectedError("A document lacks its key-derived _id.")
        identifier = document_id(document["_id"])
        if document_size(collection, identifier, document) > MAX_DOCUMENT_BYTES:
            raise DocumentRejectedError("A document exceeds Firestore's 1 MiB limit.")
        return identifier

    def upsert(self, name: str, documents: Sequence[Document], batch_size: int) -> int:
        """Idempotent ``set`` writes in atomic batches of at most 500 documents."""
        if not 1 <= batch_size <= MAX_BATCH:
            raise ValueError(f"batch_size must be from 1 to {MAX_BATCH}.")
        identifiers = [self.check_document(name, document) for document in documents]
        collection = self.client.collection(name)
        written = 0
        for start in range(0, len(documents), batch_size):
            batch = self.client.batch()
            chunk = documents[start : start + batch_size]
            for identifier, document in zip(identifiers[start:], chunk, strict=False):
                batch.set(collection.document(identifier), dict(document))
            try:
                with guard("batch write"):
                    batch.commit()
            except GcpError as error:
                raise PartialWriteError(written, len(documents), error) from None
            written += len(chunk)
        return written

    def count(self, name: str) -> int:
        value = self.aggregate(name, "count")
        # The client may return the count as a float (observed: 0.0 for an empty collection).
        if isinstance(value, float) and value.is_integer():
            value = int(value)
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise GcpError("count aggregation", "the count was not a non-negative integer")
        return value

    def read_all(self, name: str, limit: int) -> list[Document]:
        """At most ``limit`` documents; each ID must match its stored ``_id``."""
        documents: list[Document] = []
        for identifier, data in self._stream(name, limit):
            if identifier != document_id(data.get("_id")):
                raise DocumentRejectedError("A document's ID does not match its _id field.")
            documents.append(data)
        return documents

    def _stream(self, name: str, limit: int) -> Iterator[tuple[str, dict[str, object]]]:
        with guard("read documents"):
            snapshots = list(self.client.collection(name).limit(limit).get())
        for item in snapshots:
            yield item.id, dict(item.to_dict() or {})

    def create(self, collection: str, identifier: str, data: Mapping[str, object]) -> None:
        """Write a document that must not exist yet (``create`` fails on an existing ID)."""
        if "/" in identifier or not identifier:
            raise DocumentRejectedError("Document IDs may not be empty or contain '/'.")
        if document_size(collection, identifier, data) > MAX_DOCUMENT_BYTES:
            raise DocumentRejectedError("A document exceeds Firestore's 1 MiB limit.")
        with guard("create document"):
            self.client.collection(collection).document(identifier).create(dict(data))

    def documents(self, collection: str, limit: int = MAX_READ) -> list[Document]:
        """At most ``limit`` documents of a collection (one bounded read)."""
        if not 1 <= limit <= MAX_READ:
            raise ValueError(f"limit must be from 1 to {MAX_READ}.")
        return [data for _, data in self._stream(collection, limit)]

    def ledger_get(self, identifier: str) -> Document | None:
        return self.get(LEDGER, identifier)

    def ledger_insert(self, entry: Document) -> None:
        """Record acceptance exactly once (``create`` fails if the entry already exists)."""
        with guard("record acceptance"):
            self.client.collection(LEDGER).document(str(entry["_id"])).create(dict(entry))

    def ledger(self, limit: int = MAX_READ) -> list[Document]:
        return [data for _, data in self._stream(LEDGER, limit)]

    # Transactions -------------------------------------------------------------------

    def increment_in_transaction(self, collection: str, identifier: str, field_path: str) -> int:
        """Read-modify-write one counter inside a Firestore transaction; returns the value.

        Used by the capability probe: the transaction retries on contention and commits
        atomically, or not at all.
        """
        module = self.module
        reference = self.client.collection(collection).document(identifier)

        @module.transactional  # type: ignore[untyped-decorator]
        def bump(transaction: Any) -> int:
            snapshot = reference.get(transaction=transaction)
            current = (snapshot.to_dict() or {}).get(field_path, 0) if snapshot.exists else 0
            value = int(current) + 1
            transaction.set(reference, {field_path: value}, merge=True)
            return value

        with guard("transaction"):
            result: int = bump(self.client.transaction())
        return result

    def delete(self, collection: str, identifier: str) -> None:
        """Delete one document (used only for the platform's own probe documents)."""
        with guard("delete document"):
            self.client.collection(collection).document(identifier).delete()
