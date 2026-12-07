"""Documented versus verified capabilities of BigQuery (Sandbox) and Firestore (Native).

Every probe exercises the hosted service through the real adapters and records evidence:

* ``verified`` - the probe ran and its result matched;
* ``refused`` - the platform or the service refused it as expected (e.g. a Sandbox
  restriction or the byte ceiling), which is itself the evidence;
* ``failed`` - an unexpected error or mismatch (sanitised);
* ``skipped`` - not run (e.g. write probes without ``--write-probes``).

BigQuery probes store nothing: Sandbox storage is a lifetime allowance, so probes run
queries on literals and metadata calls only. Firestore probes are read-only by default;
``write_probes`` writes three documents to ``dpl_probes/<run>/items`` (a fresh subcollection
per run, so filters need only Firestore's automatic single-field indexes), pages through
them, runs two transactions and deletes them again (five writes, three deletes, a few
reads).
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from data_platform_core.config.providers import Capability

from data_platform_connectors.google.bigquery import (
    BigQueryAdapter,
    QueryRefusedError,
    SandboxRestrictionError,
)
from data_platform_connectors.google.errors import GcpError, GcpPolicyError
from data_platform_connectors.google.firestore import FirestoreAdapter
from data_platform_connectors.providers.registry import provider

Status = Literal["verified", "refused", "failed", "skipped"]
PROBE_COLLECTION = "dpl_probes"
TINY_CEILING = 1024 * 1024  # 1 MiB: below the 10 MiB BigQuery bills for INFORMATION_SCHEMA.


class ProbeMismatchError(RuntimeError):
    """A probe ran but returned something other than expected."""


@dataclass(frozen=True, slots=True)
class ProbeResult:
    service: str
    capability: Capability | None
    probe: str
    status: Status
    detail: str
    elapsed_ms: float = 0.0

    def describe(self) -> dict[str, object]:
        return {
            "service": self.service,
            "capability": None if self.capability is None else self.capability.value,
            "probe": self.probe,
            "status": self.status,
            "detail": self.detail,
            "elapsed_ms": round(self.elapsed_ms, 1),
        }


def _run(
    service: str,
    capability: Capability | None,
    probe: str,
    body: Callable[[], str],
    *,
    expect_refusal: type[Exception] | tuple[type[Exception], ...] | None = None,
) -> ProbeResult:
    started = time.perf_counter()

    def elapsed() -> float:
        return (time.perf_counter() - started) * 1000

    try:
        detail = body()
    except ProbeMismatchError as error:
        return ProbeResult(service, capability, probe, "failed", str(error), elapsed())
    except (GcpError, GcpPolicyError) as error:
        if expect_refusal is not None and isinstance(error, expect_refusal):
            return ProbeResult(service, capability, probe, "refused", str(error), elapsed())
        return ProbeResult(service, capability, probe, "failed", str(error), elapsed())
    return ProbeResult(service, capability, probe, "verified", detail, elapsed())


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise ProbeMismatchError(message)


def bigquery_probes(adapter: BigQueryAdapter) -> list[ProbeResult]:
    """Queries on literals and metadata only: nothing is stored in the Sandbox."""
    results: list[ProbeResult] = []
    service = "bigquery"

    def select() -> str:
        result = adapter.query("SELECT 1 AS health_check", operation="probe", max_rows=1)
        _expect(result.rows == ((1,),), "SELECT 1 returned an unexpected result")
        return f"bytes billed {result.job.bytes_billed}, job {result.job.state}"

    results.append(_run(service, Capability.RELATIONAL_SQL, "select", select))

    def parameters() -> str:
        named = adapter.scalar("SELECT @n + 1", {"n": 41}, operation="probe")
        positional = adapter.scalar("SELECT CONCAT(?, '-', ?)", ["a", "b"], operation="probe")
        _expect(named == 42 and positional == "a-b", "parameter binding returned wrong values")
        return "named and positional parameters bound by BigQuery"

    results.append(_run(service, Capability.RELATIONAL_SQL, "parameters", parameters))

    def dry_run() -> str:
        plan = adapter.dry_run("SELECT x FROM UNNEST([1, 2, 3]) AS x")
        _expect(plan.statement_type == "SELECT", "the dry run reported another statement type")
        return f"estimated {plan.bytes_processed} bytes, nothing billed"

    results.append(_run(service, None, "dry-run", dry_run))

    def ceiling() -> str:
        # INFORMATION_SCHEMA bills at least 10 MiB; a 1 MiB ceiling makes BigQuery refuse it.
        # The dataset's own view needs only dataset access; a region-wide view would need
        # project-level dataset permissions, which the service account deliberately lacks.
        adapter.query(
            f"SELECT COUNT(*) FROM `{adapter.settings.dataset_ref}`.INFORMATION_SCHEMA.TABLES",
            operation="probe",
            max_rows=1,
            max_bytes=TINY_CEILING,
        )
        raise ProbeMismatchError("a query above the byte ceiling was not refused")

    def ceiling_refused() -> ProbeResult:
        # Either refusal is evidence: the platform's (the dry-run estimate is already above
        # the ceiling, nothing is sent) or BigQuery's (the job fails without being billed).
        result = _run(
            service,
            None,
            "byte-ceiling",
            ceiling,
            expect_refusal=(GcpError, QueryRefusedError),
        )
        if result.status != "refused":
            return result
        if "maximum bytes billed" in result.detail:
            return ProbeResult(
                service, None, "byte-ceiling", "refused", "refused by BigQuery: " + result.detail
            )
        if "above the ceiling" in result.detail:
            return ProbeResult(
                service, None, "byte-ceiling", "refused", "refused locally: " + result.detail
            )
        return ProbeResult(service, None, "byte-ceiling", "failed", result.detail)

    results.append(ceiling_refused())

    def columnar() -> str:
        table = adapter.arrow(
            "SELECT x, x * x AS square FROM UNNEST(GENERATE_ARRAY(1, 1000)) AS x",
            operation="probe",
        )
        _expect(table.num_rows == 1000, "the Arrow result has the wrong row count")
        return f"{table.num_rows} rows as Arrow ({table.num_columns} columns)"

    results.append(_run(service, Capability.COLUMNAR_ANALYTICS, "arrow-results", columnar))

    def json_documents() -> str:
        value = adapter.scalar(
            "SELECT JSON_VALUE(JSON '{\"a\": {\"b\": 7}}', '$.a.b')", operation="probe"
        )
        _expect(value == "7", "JSON_VALUE returned an unexpected value")
        return "JSON type and JSON_VALUE path extraction"

    results.append(_run(service, Capability.JSON_DOCUMENTS, "json", json_documents))

    def search() -> str:
        found = adapter.scalar("SELECT SEARCH('data platform lab', 'platform')", operation="probe")
        _expect(found is True, "SEARCH did not find the token")
        return "SEARCH function on text (no search index created)"

    results.append(_run(service, Capability.FULL_TEXT_SEARCH, "search-function", search))

    def sandbox_dml() -> str:
        if not adapter.settings.sandbox:
            return "not in Sandbox mode"
        adapter.dry_run("DELETE FROM `nowhere.nothing` WHERE TRUE")
        raise ProbeMismatchError("DML was not refused in Sandbox mode")

    results.append(
        _run(
            service,
            Capability.TRANSACTIONS,
            "sandbox-dml-refused-locally",
            sandbox_dml,
            expect_refusal=SandboxRestrictionError,
        )
    )

    def dataset() -> str:
        found = adapter.dataset()
        return (
            f"location {found['location']}, default table expiration "
            f"{found['default_table_expiration_days']} days"
        )

    results.append(_run(service, None, "dataset-metadata", dataset))
    return results


def firestore_probes(adapter: FirestoreAdapter, *, write_probes: bool) -> list[ProbeResult]:
    results: list[ProbeResult] = []
    service = "firestore"

    def database() -> str:
        found = adapter.database()
        return f"{found['type']} in {found['location']}, edition {found['edition']}"

    results.append(_run(service, None, "database-metadata", database))

    def bounded_read() -> str:
        found = adapter.health()
        return f"read {found['documents_read']} document(s) with limit 1"

    results.append(_run(service, Capability.DOCUMENT_STORE, "bounded-read", bounded_read))

    def count() -> str:
        value = adapter.count(PROBE_COLLECTION)
        return f"count() aggregation returned {value}"

    results.append(_run(service, None, "count-aggregation", count))

    if not write_probes:
        for capability, probe in (
            (Capability.DOCUMENT_STORE, "write-read"),
            (Capability.JSON_DOCUMENTS, "nested-document"),
            (Capability.TRANSACTIONS, "transaction"),
        ):
            results.append(
                ProbeResult(service, capability, probe, "skipped", "needs --write-probes")
            )
        return results

    run = uuid.uuid4().hex[:12]
    items = f"{PROBE_COLLECTION}/{run}/items"
    identifiers = [f"item-{index}" for index in range(3)]
    written: list[str] = []
    try:

        def write_read() -> str:
            batch = adapter.client.batch()
            collection = adapter.client.collection(items)
            for index, identifier in enumerate(identifiers):
                document = {"run": run, "n": index, "nested": {"tags": ["a", "b"], "ok": True}}
                batch.set(collection.document(identifier), document)
            batch.commit()
            written.extend(identifiers)
            stored = adapter.get(items, identifiers[1])
            _expect(stored is not None and stored.get("n") == 1, "a written document differs")
            return "three documents written in one atomic batch and read back"

        results.append(_run(service, Capability.DOCUMENT_STORE, "write-read", write_read))

        def nested() -> str:
            page = adapter.query(items, filters=[("n", ">=", 1)], order_by="n", limit=1)
            _expect(len(page.documents) == 1 and page.next_after is not None, "first page")
            following = adapter.query(
                items, filters=[("n", ">=", 1)], order_by="n", limit=1, after=page.next_after
            )
            data = following.documents[0][1] if following.documents else {}
            _expect(data.get("n") == 2, "pagination did not return the next document")
            nested_value = data.get("nested")
            _expect(
                isinstance(nested_value, dict) and nested_value.get("tags") == ["a", "b"],
                "a nested map or array was not preserved",
            )
            return "filters, ordering, cursor pagination and nested maps/arrays"

        results.append(_run(service, Capability.JSON_DOCUMENTS, "nested-document", nested))

        def transaction() -> str:
            first = adapter.increment_in_transaction(items, identifiers[0], "counter")
            second = adapter.increment_in_transaction(items, identifiers[0], "counter")
            _expect((first, second) == (1, 2), "transactional increments did not serialise")
            return "two read-modify-write transactions committed in order"

        results.append(_run(service, Capability.TRANSACTIONS, "transaction", transaction))
    finally:
        for identifier in written:
            try:
                adapter.delete(items, identifier)
            except GcpError as error:
                results.append(ProbeResult(service, None, "cleanup", "failed", str(error)))
    return results


@dataclass(frozen=True, slots=True)
class CapabilityReport:
    """Probe results with the registry's documented evidence alongside."""

    results: tuple[ProbeResult, ...]

    def outcome(self, service: str, capability: Capability) -> str:
        statuses = [
            item.status
            for item in self.results
            if item.service == service and item.capability is capability
        ]
        if not statuses:
            return "not probed"
        if "failed" in statuses:
            return "failed"
        if all(status == "skipped" for status in statuses):
            return "skipped"
        if "verified" in statuses:
            return "verified"
        return "refused"

    def describe(self) -> dict[str, object]:
        services: dict[str, object] = {}
        for service in sorted({item.service for item in self.results}):
            registry = provider(service)
            services[service] = {
                capability.value: {
                    "documented": registry.evidence(capability).value,
                    "probe": self.outcome(service, capability),
                }
                for capability in Capability
                if registry.evidence(capability).value != "unknown"
            }
        failed = [item.probe for item in self.results if item.status == "failed"]
        return {
            "status": "failed" if failed else "completed",
            "capabilities": services,
            "probes": [item.describe() for item in self.results],
            "failed_probes": failed,
        }
