"""Free-tier consumption that a database login can observe, each with its basis.

* ``storage`` - the sum of ``dataSize + indexSize`` from ``dbStats`` over every database the
  login can list. Atlas applies its own accounting to the 512 MB limit, so the figure is
  *estimated*.
* ``databases``, ``collections`` and ``search-indexes`` - counted directly. They are
  *measured* when the login holds a role that lists every database (``atlasAdmin``,
  ``readWriteAnyDatabase`` or ``readAnyDatabase``), otherwise a *lower bound*.
* ``connections``, ``operations-per-second`` and the weekly transfer allowances - not exposed
  to database users on the Free tier (``serverStatus`` is unavailable), so *unknown*. They are
  read from the Atlas UI and are never treated as zero.
"""

from __future__ import annotations

from datetime import UTC, datetime

from data_platform_core.config.providers import Basis, Measurement

from data_platform_connectors.document.mongodb.capabilities import search_index_total
from data_platform_connectors.document.mongodb.settings import PROVIDER_ID
from data_platform_connectors.document.mongodb.store import MongoDocumentStore, MongoStoreError

CLUSTER_WIDE_ROLES = frozenset(
    {
        "atlasAdmin@admin",
        "readWriteAnyDatabase@admin",
        "readAnyDatabase@admin",
        "root@admin",
    }
)
UNKNOWN = (
    ("connections", "connections", "not exposed to database users on the Free tier"),
    ("operations-per-second", "operations", "not exposed to database users on the Free tier"),
    ("data-transfer-in", "bytes", "Atlas UI only (rolling 7 days)"),
    ("data-transfer-out", "bytes", "Atlas UI only (rolling 7 days)"),
)


def measure(store: MongoDocumentStore, *, provider_id: str = PROVIDER_ID) -> list[Measurement]:
    now = datetime.now(UTC).isoformat(timespec="seconds")
    try:
        roles = set(store.roles())
    except MongoStoreError:
        roles = set()
    basis = Basis.MEASURED if roles & CLUSTER_WIDE_ROLES else Basis.LOWER_BOUND
    sizes = store.database_sizes()
    listed = f"{len(sizes)} listable database(s)"
    storage = sum(item["data_bytes"] + item["index_bytes"] for item in sizes.values())
    try:
        indexes: float | None = search_index_total(store)
    except MongoStoreError:
        indexes = None
    measurements = [
        Measurement(
            provider_id,
            "storage",
            storage,
            "bytes",
            f"dbStats dataSize + indexSize over {listed}",
            now,
            Basis.ESTIMATED,
        ),
        Measurement(provider_id, "databases", len(sizes), "databases", listed, now, basis),
        Measurement(
            provider_id,
            "collections",
            sum(item["collections"] for item in sizes.values()),
            "collections",
            f"dbStats collections over {listed}",
            now,
            basis,
        ),
        Measurement(
            provider_id,
            "search-indexes",
            indexes,
            "indexes",
            f"$listSearchIndexes over {listed}",
            now,
            basis,
        ),
    ]
    measurements.extend(
        Measurement(provider_id, metric, None, unit, method, now)
        for metric, unit, method in UNKNOWN
    )
    return measurements
