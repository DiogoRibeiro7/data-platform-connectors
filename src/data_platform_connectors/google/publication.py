"""Publishing one pinned Parquet table to BigQuery (Sandbox), verified independently.

The Sandbox shapes every step:

* **No DML.** The table is written by one *load job* from in-memory Parquet with
  ``WRITE_EMPTY`` (BigQuery refuses to write into a table that already holds data). Nothing
  is ever upserted, merged or deleted.
* **Deterministic, versioned tables.** The table is ``<name>__<parquet sha256[:12]>``: new
  pins make a new table and an accepted table is never rewritten.
* **Expiry.** Sandbox tables expire 60 days after creation. The expiry is read back and
  recorded. An expired publication is reported as expired and is **never recreated
  automatically**: storage is a lifetime allowance, and deleting or expiring a table does
  not restore it.
* **A durable ledger outside the Sandbox.** A ledger table in BigQuery would expire and
  cannot take DML, so acceptance is recorded in Firestore (``dpl_bigquery_publications``,
  written with ``create``, so a pin is accepted once). The table also carries labels and a
  JSON description of its provenance.

Verification runs through a *separate* client: schema (types and modes), row count from
metadata and from SQL, key uniqueness, per-column NULL counts (one aggregate query, under
the byte ceiling), and the content SHA-256 of every row read through ``tabledata.list``
(no query job, nothing billed).
"""

from __future__ import annotations

import io
import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from importlib import import_module
from typing import Any

from data_platform_core.tables import PublicationError, SourceTable, canonical_sha256

from data_platform_connectors.google.bigquery import BigQueryAdapter, JobInfo
from data_platform_connectors.google.firestore import FirestoreAdapter
from data_platform_connectors.google.settings import BigQuerySettings

LEDGER_COLLECTION = "dpl_bigquery_publications"
SANDBOX_EXPIRY_DAYS = 60
# Catalogue type -> (BigQuery type, Arrow type factory). DuckDB TIMESTAMP is naive: DATETIME.
_TYPES: dict[str, tuple[str, str]] = {
    "VARCHAR": ("STRING", "string"),
    "SMALLINT": ("INT64", "int64"),
    "INTEGER": ("INT64", "int64"),
    "BIGINT": ("INT64", "int64"),
    "DOUBLE": ("FLOAT64", "float64"),
    "BOOLEAN": ("BOOL", "bool_"),
    "DATE": ("DATE", "date32"),
    "TIMESTAMP": ("DATETIME", "timestamp"),
}
_FIXED_SIZE = {"INT64": 8, "FLOAT64": 8, "DATE": 8, "DATETIME": 8, "BOOL": 1}
_LABEL_TEXT = re.compile(r"[^a-z0-9_-]+")


class ExpiredPublicationError(PublicationError):
    """The ledger records an accepted table that no longer exists (expired or deleted)."""


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _label(value: str) -> str:
    return _LABEL_TEXT.sub("-", value.lower())[:63]


@dataclass(frozen=True, slots=True)
class TablePlan:
    """What a BigQuery publication writes; built without a connection."""

    source: SourceTable
    settings: BigQuerySettings
    content_sha256: str

    @classmethod
    def build(cls, source: SourceTable, settings: BigQuerySettings) -> TablePlan:
        source.check_keys()
        for name, kind in source.columns:
            if kind.upper() not in _TYPES:
                raise PublicationError(f"No BigQuery mapping for column {name} ({kind}).")
        return cls(source, settings, canonical_sha256(source.column_names, source.rows))

    @property
    def table(self) -> str:
        return f"{self.source.name}__{self.source.parquet_sha256[:12]}"

    @property
    def qualified(self) -> str:
        return f"{self.settings.dataset_ref}.{self.table}"

    @property
    def ledger_id(self) -> str:
        return f"{self.source.dataset_id}@{self.source.parquet_sha256}"

    @property
    def schema(self) -> tuple[tuple[str, str, str], ...]:
        """(name, BigQuery type, mode); key columns are REQUIRED, so BigQuery enforces them."""
        return tuple(
            (
                name,
                _TYPES[kind.upper()][0],
                "REQUIRED" if name in self.source.keys else "NULLABLE",
            )
            for name, kind in self.source.columns
        )

    @property
    def labels(self) -> dict[str, str]:
        return {
            "dpl-dataset": _label(self.source.dataset_id),
            "dpl-parquet": self.source.parquet_sha256[:12],
        }

    def null_counts(self) -> list[int]:
        return [
            sum(1 for row in self.source.rows if row[index] is None)
            for index in range(len(self.source.columns))
        ]

    def logical_bytes(self) -> int:
        """BigQuery's logical size of the rows (its documented data-size rules)."""
        total = 0
        for index, (_, kind, _) in enumerate(self.schema):
            for row in self.source.rows:
                value = row[index]
                if value is None:
                    continue
                if kind == "STRING":
                    total += 2 + len(str(value).encode("utf-8"))
                else:
                    total += _FIXED_SIZE[kind]
        return total

    def parquet_bytes(self) -> bytes:
        """The source rows as Parquet with explicit, BigQuery-compatible Arrow types."""
        pa = import_module("pyarrow")
        parquet = import_module("pyarrow.parquet")
        arrays = []
        for index, (_, kind) in enumerate(self.source.columns):
            factory = getattr(pa, _TYPES[kind.upper()][1])
            arrow_type = factory("us") if kind.upper() == "TIMESTAMP" else factory()
            arrays.append(pa.array([row[index] for row in self.source.rows], type=arrow_type))
        table = pa.Table.from_arrays(arrays, names=list(self.source.column_names))
        buffer = io.BytesIO()
        parquet.write_table(table, buffer, compression="zstd")
        return buffer.getvalue()

    def description(self) -> str:
        return json.dumps(
            {
                "publisher": "data-platform-lab",
                "dataset_id": self.source.dataset_id,
                "catalog_sha256": self.source.catalog_sha256,
                "parquet_sha256": self.source.parquet_sha256,
                "content_sha256": self.content_sha256,
                "key": list(self.source.keys),
            },
            sort_keys=True,
        )

    def describe(self) -> dict[str, object]:
        return {
            "dataset_id": self.source.dataset_id,
            "catalog_sha256": self.source.catalog_sha256,
            "parquet_sha256": self.source.parquet_sha256,
            "content_sha256": self.content_sha256,
            "rows": len(self.source.rows),
            "project": self.settings.project.project_id,
            "dataset": self.settings.dataset,
            "location": self.settings.location,
            "table": self.table,
            "key": list(self.source.keys),
            "columns": [f"{name} {kind} {mode}" for name, kind, mode in self.schema],
            "write": "one load job from Parquet, WRITE_EMPTY (no DML)",
            "estimated_logical_bytes": self.logical_bytes(),
            "expiry": (
                f"{SANDBOX_EXPIRY_DAYS} days after creation (Sandbox); never recreated "
                "automatically"
                if self.settings.sandbox
                else "the dataset's default table expiration"
            ),
            "storage_note": "counts against the 10 GiB lifetime Sandbox allowance; deleting "
            "or expiring the table does not restore it",
            "ledger": f"Firestore {LEDGER_COLLECTION}/{self.ledger_id}",
        }


@dataclass(frozen=True, slots=True)
class Receipt:
    status: str
    plan: TablePlan
    gates: dict[str, str]
    table: dict[str, object]
    load_job: JobInfo | None
    started_at: str
    finished_at: str

    def describe(self) -> dict[str, object]:
        return {
            "status": self.status,
            **self.plan.describe(),
            "gates": dict(self.gates),
            "table_metadata": dict(self.table),
            "load_job": None if self.load_job is None else self.load_job.describe(),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


def _quote(name: str) -> str:
    return f"`{name}`"  # Column names are plain identifiers (checked by SourceTable).


def verify(plan: TablePlan, reader: BigQueryAdapter) -> tuple[dict[str, str], dict[str, object]]:
    """Acceptance gates through ``reader`` (a separate client); returns gates and metadata."""
    gates: dict[str, str] = {}
    info = reader.table_info(plan.table)
    if info is None:
        raise PublicationError(f"{plan.table} does not exist (never created, expired or deleted).")
    if tuple(reader.schema(plan.table)) != plan.schema:
        raise PublicationError(f"The schema of {plan.table} differs from the contract.")
    gates["schema"] = "passed"
    expected = len(plan.source.rows)
    if info.get("rows") != expected:
        raise PublicationError(f"Table metadata of {plan.table} reports another row count.")
    keys = ", ".join(_quote(key) for key in plan.source.keys)
    nulls = ", ".join(f"COUNTIF({_quote(name)} IS NULL)" for name in plan.source.column_names)
    sql = (
        f"SELECT COUNT(*), COUNT(DISTINCT TO_JSON_STRING(STRUCT({keys}))), {nulls} "
        f"FROM `{plan.qualified}`"
    )
    result = reader.query(sql, operation="verify publication", max_rows=1)
    count, distinct, *null_counts = result.rows[0]
    if count != expected:
        raise PublicationError(f"{plan.table} holds {count} rows, not the source's {expected}.")
    gates["row-count"] = "passed"
    if distinct != count:
        raise PublicationError(f"{plan.table} has duplicate keys.")
    gates["key-uniqueness"] = "passed"
    if list(null_counts) != plan.null_counts():
        raise PublicationError(f"NULL counts of {plan.table} differ from the source.")
    gates["null-counts"] = "passed"
    rows = reader.read_rows(plan.table, plan.source.column_names, max_rows=expected)
    if canonical_sha256(plan.source.column_names, rows) != plan.content_sha256:
        raise PublicationError(f"Content of {plan.table} differs from the source.")
    gates["content-sha256"] = "passed"
    if plan.settings.sandbox and not info.get("expires"):
        raise PublicationError("A Sandbox table without an expiry contradicts the Sandbox.")
    gates["expiry-recorded"] = "passed"
    return gates, info


def accepted(plan: TablePlan, ledger: FirestoreAdapter) -> dict[str, object] | None:
    return ledger.get(LEDGER_COLLECTION, plan.ledger_id)


def publish(
    plan: TablePlan,
    writer: BigQueryAdapter,
    reader: BigQueryAdapter,
    ledger_writer: FirestoreAdapter,
    ledger_reader: FirestoreAdapter,
    *,
    clock: Callable[[], str] = _now,
) -> Receipt:
    """Load (or recover), verify through ``reader``, label, then record acceptance once."""
    started = clock()
    existing = accepted(plan, ledger_reader)
    if existing is not None:
        if (
            existing.get("content_sha256") != plan.content_sha256
            or existing.get("table") != plan.table
        ):
            raise PublicationError("The ledger records different content for this Parquet pin.")
        if writer.table_info(plan.table) is None:
            raise ExpiredPublicationError(
                f"{plan.table} was accepted (expiry {existing.get('expires')}) and no longer "
                "exists. Expired tables are never recreated automatically; the lifetime "
                "storage it used is not restored."
            )
        gates, info = verify(plan, reader)
        return Receipt("reused", plan, gates, info, None, started, clock())
    job: JobInfo | None = None
    if writer.table_info(plan.table) is not None:
        status = "recovered"  # Loaded by an earlier run that did not record acceptance.
    else:
        job = writer.load_parquet(plan.table, plan.parquet_bytes(), plan.schema, labels=plan.labels)
        status = "published"
    gates, info = verify(plan, reader)
    writer.label_table(plan.table, {**plan.labels, "dpl-status": "accepted"}, plan.description())
    info = reader.table_info(plan.table) or info  # Metadata as accepted, labels included.
    entry: dict[str, object] = {
        "_id": plan.ledger_id,
        "dataset_id": plan.source.dataset_id,
        "catalog_sha256": plan.source.catalog_sha256,
        "parquet_sha256": plan.source.parquet_sha256,
        "content_sha256": plan.content_sha256,
        "project": plan.settings.project.project_id,
        "dataset": plan.settings.dataset,
        "table": plan.table,
        "rows": len(plan.source.rows),
        "bytes": info.get("bytes"),
        "created": info.get("created"),
        "expires": info.get("expires"),
        "load_job_id": None if job is None else job.job_id,
        "accepted_at": clock(),
    }
    ledger_writer.create(LEDGER_COLLECTION, plan.ledger_id, entry)
    seen = accepted(plan, ledger_reader)
    if seen is None or seen.get("content_sha256") != plan.content_sha256:
        raise PublicationError("The verifying session cannot see the recorded acceptance.")
    gates["ledger"] = "passed"
    return Receipt(status, plan, gates, info, job, started, clock())


def reverify(
    plan: TablePlan, reader: BigQueryAdapter, ledger: FirestoreAdapter
) -> dict[str, object]:
    """Read-only re-verification of an accepted publication (or its expiry)."""
    entry = accepted(plan, ledger)
    if entry is None:
        raise PublicationError("No accepted BigQuery publication exists for these pins.")
    if entry.get("content_sha256") != plan.content_sha256 or entry.get("table") != plan.table:
        raise PublicationError("The ledger records different content for these pins.")
    if reader.table_info(plan.table) is None:
        return {
            "status": "expired",
            "table": plan.table,
            "expires": entry.get("expires"),
            "accepted_at": entry.get("accepted_at"),
            "note": "never recreated automatically",
        }
    gates, info = verify(plan, reader)
    return {
        "status": "verified",
        "table": plan.table,
        "rows": len(plan.source.rows),
        "content_sha256": plan.content_sha256,
        "accepted_at": entry.get("accepted_at"),
        "expires": info.get("expires"),
        "gates": gates,
    }


def ledger_entries(ledger: FirestoreAdapter) -> list[dict[str, object]]:
    """Accepted BigQuery publications (one bounded read)."""
    found: list[dict[str, Any]] = ledger.documents(LEDGER_COLLECTION)
    return sorted(found, key=lambda item: str(item.get("accepted_at")))
