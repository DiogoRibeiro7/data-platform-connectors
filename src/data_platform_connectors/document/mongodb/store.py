"""A PyMongo document store for one database, with sanitised errors.

PyMongo errors can quote host names, user names or server messages, so every failure is
re-raised as :class:`MongoStoreError` with an operation, a fixed category and the server's
numeric code only, and the original exception is not chained. PyMongo is imported on first
use (``poetry install --extras mongodb``); tests inject a driver with the same two names
(``MongoClient`` and ``ReplaceOne``).
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from importlib import import_module
from typing import Any

from data_platform_connectors.document.mongodb.settings import MongoSettings
from data_platform_connectors.document.publication import LEDGER, Document

MAX_BATCH = 1_000
_SYSTEM_DATABASES = frozenset({"admin", "local", "config"})
_CODES: dict[int, str] = {
    18: "authentication failed",
    13: "not authorised for this operation",
    11000: "duplicate key",
    121: "a document failed collection validation",
    48: "the collection already exists",
    26: "namespace not found",
    50: "the operation exceeded its time limit",
    115: "the command is not supported here",
    20: "the operation is not allowed",
    8000: "Atlas rejected the request",
}
# Atlas reports several conditions as code 8000 (AtlasError). The message is matched against
# these fixed phrases to choose a category; it is never included in the error.
_ATLAS_PHRASES: tuple[tuple[str, str], ...] = (
    ("bad auth", "authentication failed (check the user name and password)"),
    ("authentication failed", "authentication failed (check the user name and password)"),
    ("space quota", "the free-tier storage quota is exceeded"),
    ("not allowed in this atlas tier", "the command is not available on this tier"),
    ("is not supported", "the command is not available on this tier"),
)


def _atlas_category(error: BaseException) -> str:
    text = str(error).lower()
    for phrase, category in _ATLAS_PHRASES:
        if phrase in text:
            return category
    return _CODES[8000]


class MongoStoreError(RuntimeError):
    """A sanitised MongoDB failure."""

    def __init__(self, operation: str, category: str, code: int | None = None) -> None:
        detail = f" (MongoDB code {code})" if code is not None else ""
        super().__init__(f"{operation} failed: {category}{detail}.")
        self.operation = operation
        self.category = category
        self.code = code


def sanitise(operation: str, error: BaseException) -> MongoStoreError:
    """A fixed description of ``error``; never its message."""
    if isinstance(error, MongoStoreError):
        return error
    name = type(error).__name__
    if name == "BulkWriteError":
        details = getattr(error, "details", None) or {}
        first = (details.get("writeErrors") or [{}])[0]
        inner = first.get("code") if isinstance(first, Mapping) else None
        if isinstance(inner, int) and not isinstance(inner, bool):
            return MongoStoreError(operation, _CODES.get(inner, "a bulk write was rejected"), inner)
        return MongoStoreError(operation, "a bulk write was rejected")
    raw = getattr(error, "code", None)
    code = raw if isinstance(raw, int) and not isinstance(raw, bool) else None
    if code == 8000:
        return MongoStoreError(operation, _atlas_category(error), code)
    if code is not None:
        return MongoStoreError(operation, _CODES.get(code, "the server rejected the request"), code)
    if name in {"ServerSelectionTimeoutError", "NetworkTimeout", "AutoReconnect"}:
        return MongoStoreError(
            operation, "no server reachable (check the network access list and host)"
        )
    if name in {"ConfigurationError", "InvalidURI"}:
        return MongoStoreError(operation, "the connection settings were rejected by the driver")
    return MongoStoreError(operation, f"unexpected {name}")


@contextmanager
def guard(operation: str) -> Iterator[None]:
    """Re-raise any failure inside the block as a sanitised :class:`MongoStoreError`."""
    try:
        yield
    except MongoStoreError:
        raise
    except Exception as error:
        raise sanitise(operation, error) from None


def load_driver() -> Any:
    try:
        return import_module("pymongo")
    except ImportError:
        raise MongoStoreError(
            "connect", "PyMongo is not installed (poetry install --extras mongodb)"
        ) from None


class MongoDocumentStore:
    """One database through one client; implements :class:`DocumentSink`."""

    schema_enforcement = "server"  # Collections carry a $jsonSchema validator.

    def __init__(self, settings: MongoSettings, *, driver: Any | None = None) -> None:
        self._settings = settings
        self._driver = driver
        self._client: Any = None

    @property
    def settings(self) -> MongoSettings:
        return self._settings

    @property
    def driver(self) -> Any:
        if self._driver is None:
            self._driver = load_driver()
        return self._driver

    @property
    def client(self) -> Any:
        if self._client is None:
            with guard("connect"):
                self._client = self.driver.MongoClient(
                    self._settings.uri.reveal(), **self._settings.client_options()
                )
        return self._client

    @property
    def database(self) -> Any:
        return self.client[self._settings.database]

    def close(self) -> None:
        if self._client is not None:
            with suppress(Exception):
                self._client.close()
            self._client = None

    def __enter__(self) -> MongoDocumentStore:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # Server -------------------------------------------------------------------------

    def ping(self) -> None:
        with guard("ping"):
            self.client.admin.command("ping")

    def server_info(self) -> dict[str, object]:
        with guard("server info"):
            build = self.client.admin.command("buildInfo")
            hello = self.client.admin.command("hello")
        return {
            "version": build.get("version"),
            "replica_set": "setName" in hello,
            "max_wire_version": hello.get("maxWireVersion"),
            "logical_session_timeout_minutes": hello.get("logicalSessionTimeoutMinutes"),
        }

    def roles(self) -> list[str]:
        """The authenticated user's roles as ``role@database`` (no user name)."""
        with guard("connection status"):
            status = self.client.admin.command("connectionStatus")
        roles = status.get("authInfo", {}).get("authenticatedUserRoles", [])
        return sorted({f"{item.get('role')}@{item.get('db')}" for item in roles})

    # DocumentSink -------------------------------------------------------------------

    def collection_names(self) -> list[str]:
        with guard("list collections"):
            return sorted(self.database.list_collection_names())

    def collection_exists(self, name: str) -> bool:
        return name in self.collection_names()

    def validator(self, name: str) -> Mapping[str, object] | None:
        with guard("read validator"):
            for info in self.database.list_collections(filter={"name": name}):
                found = info.get("options", {}).get("validator", {}).get("$jsonSchema")
                return None if found is None else dict(found)
        return None

    def ensure_collection(self, name: str, schema: Mapping[str, object]) -> None:
        """Create the collection with its validator, or confirm an identical one exists."""
        if self.collection_exists(name):
            if dict(self.validator(name) or {}) != dict(schema):
                raise MongoStoreError("ensure collection", "an existing validator differs")
            return
        with guard("create collection"):
            self.database.create_collection(
                name,
                validator={"$jsonSchema": dict(schema)},
                validationLevel="strict",
                validationAction="error",
            )

    def upsert(self, name: str, documents: Sequence[Document], batch_size: int) -> int:
        if not 1 <= batch_size <= MAX_BATCH:
            raise ValueError(f"batch_size must be from 1 to {MAX_BATCH}.")
        collection = self.database[name]
        written = 0
        for start in range(0, len(documents), batch_size):
            batch = documents[start : start + batch_size]
            with guard("bulk upsert"):
                requests = [
                    self.driver.ReplaceOne({"_id": item["_id"]}, item, upsert=True)
                    for item in batch
                ]
                result = collection.bulk_write(requests, ordered=False)
            if not getattr(result, "acknowledged", False):
                raise MongoStoreError("bulk upsert", "the server did not acknowledge the batch")
            written += len(batch)
        return written

    def count(self, name: str) -> int:
        with guard("count"):
            return int(self.database[name].count_documents({}))

    def read_all(self, name: str, limit: int) -> list[Document]:
        with guard("read"):
            return [dict(item) for item in self.database[name].find({}).limit(limit)]

    def ledger_get(self, identifier: str) -> Document | None:
        with guard("read ledger"):
            found = self.database[LEDGER].find_one({"_id": identifier})
        return None if found is None else dict(found)

    def ledger_insert(self, entry: Document) -> None:
        with guard("record acceptance"):
            self.database[LEDGER].insert_one(dict(entry))

    def ledger(self) -> list[Document]:
        with guard("read ledger"):
            return [dict(item) for item in self.database[LEDGER].find({}).sort("_id", 1)]

    # Inspection ---------------------------------------------------------------------

    def inspect(self) -> list[dict[str, object]]:
        """Collections with counts, sizes and index names (read-only)."""
        result: list[dict[str, object]] = []
        for name in self.collection_names():
            with guard("collection stats"):
                stats = self.database.command("collStats", name)
                indexes = sorted(self.database[name].index_information())
            result.append(
                {
                    "collection": name,
                    "documents": stats.get("count"),
                    "size_bytes": stats.get("size"),
                    "storage_bytes": stats.get("storageSize"),
                    "index_bytes": stats.get("totalIndexSize"),
                    "indexes": indexes,
                    "validated": self.validator(name) is not None,
                }
            )
        return result

    def database_sizes(self) -> dict[str, dict[str, int]]:
        """Data, index and collection counts for each user database this login can list."""
        sizes: dict[str, dict[str, int]] = {}
        with guard("list databases"):
            names = list(self.client.list_database_names())
        for name in names:
            if name in _SYSTEM_DATABASES:
                continue
            with guard("database stats"):
                stats = self.client[name].command("dbStats")
            sizes[name] = {
                "data_bytes": int(stats.get("dataSize", 0)),
                "storage_bytes": int(stats.get("storageSize", 0)),
                "index_bytes": int(stats.get("indexSize", 0)),
                "collections": int(stats.get("collections", 0)),
            }
        return sizes
