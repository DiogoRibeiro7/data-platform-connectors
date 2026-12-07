"""BigQuery Sandbox and Firestore free-tier consumption, each figure with its basis.

BigQuery (no query is run; both sources are free metadata calls):

* ``storage-lifetime`` - the sum of ``num_bytes`` of the dataset's current tables. The
  Sandbox allowance is *lifetime*: expired and deleted tables still count but are no longer
  listed, so the figure is a *lower bound*.
* ``query-bytes`` - bytes billed by this principal's finished jobs since the start of the
  calendar month (UTC), from ``jobs.list``. Other principals' jobs are not listed, so it is a
  *lower bound*.

Firestore (Cloud Monitoring ``timeSeries.list``; reading metrics needs no billing but does
need ``monitoring.timeSeries.list``):

* ``document-reads``, ``document-writes``, ``document-deletes`` - operations since midnight
  Pacific time, when the free daily quota resets. Monitoring data arrives with a delay of a
  few minutes, so each is a *lower bound*.
* ``storage`` - the latest sample of data and index storage, sampled periodically: a *lower
  bound* for the same reason.
* ``outbound-transfer`` - not read: *unknown*.

``timeSeries.list`` requires billing (observed: HTTP 403 "This API method requires billing to
be enabled"), so in this project every Monitoring figure is *unknown*. Storage then falls
back to an *estimate* of what the platform itself wrote: the ``estimated_storage_bytes``
recorded with each Firestore publication, plus the platform's ledger and contract documents
(sized with Firestore's storage rules, index entries included). The daily operation counts
stay unknown: without billing, an exhausted free quota makes Firestore refuse requests
rather than bill.

A figure that cannot be read is unknown (with the sanitised reason), never zero. Paid
monitoring is never enabled to obtain one.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote, urlencode
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from data_platform_core.config.providers import Basis, Measurement

from data_platform_connectors.document.publication import LEDGER
from data_platform_connectors.google.auth import Transport
from data_platform_connectors.google.bigquery import BigQueryAdapter
from data_platform_connectors.google.errors import GcpError, GcpPolicyError, from_http, guard
from data_platform_connectors.google.firestore import (
    CONTRACTS,
    MAX_READ,
    FirestoreAdapter,
    document_id,
    estimated_storage,
)
from data_platform_connectors.google.settings import FirestoreSettings

MONITORING_URL = "https://monitoring.googleapis.com/v3/projects/{project}/timeSeries"
METRICS = {
    "document-reads": "firestore.googleapis.com/document/read_ops_count",
    "document-writes": "firestore.googleapis.com/document/write_ops_count",
    "document-deletes": "firestore.googleapis.com/document/delete_ops_count",
}
STORAGE_METRIC = "firestore.googleapis.com/storage/data_and_index_storage_bytes"
MAX_PAGES = 20


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def month_start(now: datetime) -> datetime:
    return now.astimezone(UTC).replace(day=1, hour=0, minute=0, second=0, microsecond=0)


def pacific_midnight(now: datetime) -> datetime:
    """Midnight America/Los_Angeles today, when Firestore's free daily quota resets."""
    zone = ZoneInfo("America/Los_Angeles")
    local = now.astimezone(zone)
    return local.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(UTC)


def bigquery_measurements(
    adapter: BigQueryAdapter, *, now: datetime
) -> tuple[list[Measurement], dict[str, object]]:
    stamp = _iso(now)
    measurements: list[Measurement] = []
    observations: dict[str, object] = {}
    try:
        tables = adapter.tables()
        stored = sum(size for item in tables if isinstance(size := item.get("bytes"), int))
        measurements.append(
            Measurement(
                "bigquery",
                "storage-lifetime",
                float(stored),
                "bytes",
                f"num_bytes of {len(tables)} current table(s); expired or deleted tables "
                "still count against the lifetime allowance",
                stamp,
                Basis.LOWER_BOUND,
            )
        )
        observations["tables"] = len(tables)
    except GcpError as error:
        measurements.append(
            Measurement("bigquery", "storage-lifetime", None, "bytes", error.category, stamp)
        )
    try:
        billed, jobs, truncated = adapter.billed_since(month_start(now))
        measurements.append(
            Measurement(
                "bigquery",
                "query-bytes",
                float(billed),
                "bytes",
                f"bytes billed by {jobs} job(s) of this principal since {_iso(month_start(now))}"
                + (" (listing truncated)" if truncated else ""),
                stamp,
                Basis.LOWER_BOUND,
            )
        )
    except GcpError as error:
        measurements.append(
            Measurement("bigquery", "query-bytes", None, "bytes", error.category, stamp)
        )
    return measurements, observations


def _series(
    transport: Transport,
    project: str,
    metric: str,
    start: datetime,
    end: datetime,
) -> list[Mapping[str, Any]]:
    """Every time series of ``metric`` in the interval (bounded pagination)."""
    found: list[Mapping[str, Any]] = []
    token: str | None = None
    for _ in range(MAX_PAGES):
        query = {
            "filter": f'metric.type = "{metric}"',
            "interval.startTime": _iso(start),
            "interval.endTime": _iso(end),
            "view": "FULL",
        }
        if token:
            query["pageToken"] = token
        url = MONITORING_URL.format(project=quote(project, safe="")) + "?" + urlencode(query)
        with guard("read monitoring"):
            status, body = transport("GET", url, None)
        if not 200 <= status < 300:
            raise from_http("read monitoring", status, body)
        series = body.get("timeSeries") or []
        if isinstance(series, list):
            found.extend(item for item in series if isinstance(item, Mapping))
        token = str(body.get("nextPageToken") or "") or None
        if token is None:
            return found
    raise GcpError("read monitoring", "too many pages of monitoring data")


def _for_database(series: list[Mapping[str, Any]], database: str) -> list[Mapping[str, Any]]:
    def matches(item: Mapping[str, Any]) -> bool:
        resource = item.get("resource")
        labels = resource.get("labels", {}) if isinstance(resource, Mapping) else {}
        found = labels.get("database_id") if isinstance(labels, Mapping) else None
        return found is None or found == database

    return [item for item in series if matches(item)]


def _value(point: Mapping[str, Any]) -> float:
    value = point.get("value")
    if not isinstance(value, Mapping):
        return 0.0
    for key in ("int64Value", "doubleValue"):
        if key in value:
            return float(value[key])
    return 0.0


# The platform's own bookkeeping collections (the BigQuery ledger lives in Firestore too).
_PLATFORM_COLLECTIONS = (LEDGER, CONTRACTS, "dpl_bigquery_publications")


def estimated_platform_storage(store: FirestoreAdapter) -> tuple[float, str]:
    """Storage the platform wrote: publications' recorded estimates plus bookkeeping."""
    total = 0
    publications = 0
    for collection in _PLATFORM_COLLECTIONS:
        documents = store.documents(collection, MAX_READ)
        if len(documents) >= MAX_READ:
            raise GcpPolicyError(f"{collection} holds too many documents to estimate.")
        sized = [{**item, "_id": item.get("_id", document_id(item))} for item in documents]
        total += estimated_storage(collection, sized)
        if collection == LEDGER:
            for entry in documents:
                recorded = entry.get("estimated_storage_bytes")
                if isinstance(recorded, int):
                    total += recorded
                    publications += 1
    method = (
        f"estimate of platform-written data: {publications} publication(s) with a recorded "
        "estimate, plus ledgers and contracts (Cloud Monitoring requires billing)"
    )
    return float(total), method


def firestore_measurements(
    transport: Transport,
    settings: FirestoreSettings,
    *,
    now: datetime,
    store: FirestoreAdapter | None = None,
) -> tuple[list[Measurement], dict[str, object]]:
    stamp = _iso(now)
    project = settings.project.project_id
    measurements: list[Measurement] = []
    observations: dict[str, object] = {}
    try:
        since: datetime | None = pacific_midnight(now)
    except ZoneInfoNotFoundError:
        since = None
    for name, metric in METRICS.items():
        if since is None:
            reason = "time-zone data for America/Los_Angeles is not installed"
            measurements.append(Measurement("firestore", name, None, "operations", reason, stamp))
            continue
        try:
            found = _series(transport, project, metric, since, now)
            series = _for_database(found, settings.database)
            total = sum(_value(point) for item in series for point in item.get("points", []))
            measurements.append(
                Measurement(
                    "firestore",
                    name,
                    total,
                    "operations",
                    f"Cloud Monitoring {metric.rsplit('/', 1)[-1]} since {_iso(since)} "
                    "(midnight Pacific); delayed by a few minutes",
                    stamp,
                    Basis.LOWER_BOUND,
                )
            )
        except GcpError as error:
            measurements.append(
                Measurement("firestore", name, None, "operations", error.category, stamp)
            )
    try:
        series = _for_database(
            _series(transport, project, STORAGE_METRIC, now - timedelta(days=2), now),
            settings.database,
        )
        latest = [item["points"][0] for item in series if item.get("points")]
        if latest:
            measurements.append(
                Measurement(
                    "firestore",
                    "storage",
                    sum(_value(point) for point in latest),
                    "bytes",
                    "Cloud Monitoring data_and_index_storage_bytes, latest sample",
                    stamp,
                    Basis.LOWER_BOUND,
                )
            )
        else:
            measurements.append(
                Measurement(
                    "firestore", "storage", None, "bytes", "no storage sample in 48 hours", stamp
                )
            )
    except GcpError as error:
        measurements.append(
            _estimated_storage(store, stamp, error)
            if store is not None
            else Measurement("firestore", "storage", None, "bytes", error.category, stamp)
        )
    measurements.append(
        Measurement("firestore", "outbound-transfer", None, "bytes", "not read", stamp)
    )
    observations["daily_reset"] = None if since is None else _iso(since)
    return measurements, observations


def _estimated_storage(store: FirestoreAdapter, stamp: str, cause: GcpError) -> Measurement:
    try:
        value, method = estimated_platform_storage(store)
    except (GcpError, GcpPolicyError) as error:
        return Measurement(
            "firestore", "storage", None, "bytes", f"{cause.category}; {error}", stamp
        )
    return Measurement("firestore", "storage", value, "bytes", method, stamp, Basis.ESTIMATED)


def projected(
    measurements: list[Measurement], provider: str, metric: str, extra: float, why: str
) -> list[Measurement]:
    """Add ``extra`` to one measured figure (e.g. a publication's planned bytes).

    An unknown figure stays unknown: adding to nothing would invent a measurement.
    """
    result: list[Measurement] = []
    for item in measurements:
        if item.provider_id == provider and item.metric == metric and item.value is not None:
            item = Measurement(
                item.provider_id,
                item.metric,
                item.value + extra,
                item.unit,
                f"{item.method}; plus {why}",
                item.measured_at,
                item.basis,
            )
        result.append(item)
    return result
