"""Documented provider profiles: the vendors' published free tiers, capabilities and sources.

A profile is a :class:`~data_platform_core.config.providers.Provider` holding public vendor
facts only:

* the supplier, and the service and plan as the vendor offers them;
* the capabilities the vendor documents for that plan (``documented``) or documents as
  unavailable on it (``unsupported``); a capability not listed is ``unknown``;
* the documented free-tier quotas, each with the page it comes from and, where that page says
  more, a note. Where the documentation gives "GB" without saying decimal or binary, the
  smaller decimal value is recorded so thresholds trigger early;
* the category and engine, and the vendor's main free-tier documentation page (``docs``).

Every field that describes a deployment is left empty: ``env_file`` is ``None``,
``spending_guard`` and ``auth`` are empty strings, ``credential_references`` is empty, and
``status`` is ``inactive``, because a profile is documentation that nothing has contacted.
Which providers a deployment uses, its own resources (clusters, databases, datasets,
locations), the evidence its probes verified, its spending guards, settings files and status
belong to that deployment. It registers its own providers with
:func:`~data_platform_connectors.providers.registry.install_providers`, for example built from
a profile with :func:`dataclasses.replace`; this module registers nothing.

:func:`drift` lists where a deployment's provider departs from its profile. A deployment may
raise a ``documented`` capability to ``verified`` and append its own details to the service and
the plan; every other public fact must agree. Free tiers change: each quota names its source,
which is where to check a figure.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from data_platform_core.config.providers import (
    GB,
    GIB,
    Capability,
    Evidence,
    Provider,
    ProviderStatus,
    Quota,
)

_R2_PRICING = "https://developers.cloudflare.com/r2/pricing/"
_NEON_PLANS = "https://neon.com/docs/introduction/plans"
_TIDB_LIMITS = "https://docs.pingcap.com/tidbcloud/serverless-limitations/"
_TIDB_PRICING = "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/"
_ATLAS_FREE = "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/"
_ATLAS_SEARCH = "https://www.mongodb.com/docs/atlas/atlas-search/limitations/"
_MOTHERDUCK_PRICING = "https://motherduck.com/pricing/"
_MOTHERDUCK_BILLING = "https://motherduck.com/docs/about-motherduck/billing/pricing/"
_BIGQUERY_SANDBOX = "https://docs.cloud.google.com/bigquery/docs/sandbox"
_FIRESTORE_PRICING = "https://firebase.google.com/docs/firestore/pricing"


def _profile(
    *,
    provider_id: str,
    supplier: str,
    service: str,
    plan: str,
    capabilities: Mapping[Capability, Evidence],
    quotas: tuple[Quota, ...],
    docs: str,
    category: str,
    engine: str,
) -> Provider:
    """Build a profile: the vendor's facts, with every deployment field left empty."""
    return Provider(
        provider_id=provider_id,
        supplier=supplier,
        service=service,
        plan=plan,
        env_file=None,
        capabilities=MappingProxyType(dict(capabilities)),
        quotas=quotas,
        spending_guard="",
        docs=docs,
        category=category,
        engine=engine,
        status=ProviderStatus.INACTIVE,
    )


CLOUDFLARE_R2 = _profile(
    provider_id="cloudflare-r2",
    supplier="Cloudflare",
    service="R2 object storage (S3-compatible API)",
    plan="Free tier (Standard storage)",
    capabilities={Capability.OBJECT_STORAGE: Evidence.DOCUMENTED},
    quotas=(
        Quota(
            "storage",
            10 * GB,
            "bytes",
            "month-average",
            "account",
            _R2_PRICING,
            "10 GB-month of Standard storage.",
        ),
        Quota(
            "class-a-operations",
            1_000_000,
            "operations",
            "month",
            "account",
            _R2_PRICING,
            "Writes, lists and other mutating operations.",
        ),
        Quota(
            "class-b-operations",
            10_000_000,
            "operations",
            "month",
            "account",
            _R2_PRICING,
            "Reads (GET/HEAD).",
        ),
    ),
    docs=_R2_PRICING,
    category="object-storage",
    engine="r2",
)

NEON = _profile(
    provider_id="neon",
    supplier="Neon",
    service="Serverless PostgreSQL",
    plan="Free",
    capabilities={
        Capability.RELATIONAL_SQL: Evidence.DOCUMENTED,
        Capability.TRANSACTIONS: Evidence.DOCUMENTED,
        Capability.JSON_DOCUMENTS: Evidence.DOCUMENTED,
        Capability.FULL_TEXT_SEARCH: Evidence.DOCUMENTED,
    },
    quotas=(
        Quota(
            "storage",
            1 * GB,
            "bytes",
            "instant",
            "project",
            _NEON_PLANS,
            "Writes fail when the project exceeds its storage allowance.",
        ),
        Quota(
            "compute",
            100,
            "cu-hours",
            "month",
            "project",
            _NEON_PLANS,
            "Compute is suspended (SQLSTATE 53000) when exhausted.",
        ),
        Quota("network-transfer", 5 * GB, "bytes", "month", "project", _NEON_PLANS),
        Quota("branches", 10, "branches", "instant", "project", _NEON_PLANS),
    ),
    docs=_NEON_PLANS,
    category="relational",
    engine="postgresql",
)

TIDB_STARTER = _profile(
    provider_id="tidb-starter",
    supplier="PingCAP",
    service="TiDB Cloud Starter (MySQL-compatible, distributed)",
    plan="Starter",
    capabilities={
        Capability.RELATIONAL_SQL: Evidence.DOCUMENTED,
        Capability.TRANSACTIONS: Evidence.DOCUMENTED,
        Capability.DISTRIBUTED_TRANSACTIONS: Evidence.DOCUMENTED,
        Capability.COLUMNAR_ANALYTICS: Evidence.DOCUMENTED,
        Capability.JSON_DOCUMENTS: Evidence.DOCUMENTED,
        Capability.VECTOR_STORAGE: Evidence.DOCUMENTED,
        Capability.VECTOR_SIMILARITY: Evidence.DOCUMENTED,
        Capability.VECTOR_INDEX: Evidence.DOCUMENTED,
        Capability.FULL_TEXT_SEARCH: Evidence.DOCUMENTED,
    },
    quotas=(
        Quota(
            "row-storage",
            5 * GIB,
            "bytes",
            "instant",
            "instance",
            _TIDB_PRICING,
            "Free allowance for each of the first five instances.",
        ),
        Quota(
            "columnar-storage",
            5 * GIB,
            "bytes",
            "instant",
            "instance",
            _TIDB_PRICING,
            "TiFlash replicas; Starter keeps two replicas of each table.",
        ),
        Quota(
            "request-units",
            50_000_000,
            "request-units",
            "month",
            "instance",
            _TIDB_PRICING,
            "New connections are refused when exhausted at $0.",
        ),
        Quota("connections", 400, "connections", "instant", "instance", _TIDB_LIMITS),
    ),
    docs=_TIDB_PRICING,
    category="relational",
    engine="tidb",
)

MONGODB_ATLAS = _profile(
    provider_id="mongodb-atlas",
    supplier="MongoDB",
    service="MongoDB Atlas document database",
    plan="Free (M0)",
    capabilities={
        Capability.DOCUMENT_STORE: Evidence.DOCUMENTED,
        Capability.JSON_DOCUMENTS: Evidence.DOCUMENTED,
        Capability.TRANSACTIONS: Evidence.DOCUMENTED,
        Capability.CHANGE_STREAMS: Evidence.DOCUMENTED,
        Capability.FULL_TEXT_SEARCH: Evidence.DOCUMENTED,
        Capability.VECTOR_STORAGE: Evidence.DOCUMENTED,
        Capability.VECTOR_SIMILARITY: Evidence.DOCUMENTED,
        Capability.VECTOR_INDEX: Evidence.DOCUMENTED,
        Capability.RELATIONAL_SQL: Evidence.UNSUPPORTED,
    },
    quotas=(
        Quota(
            "storage",
            0.5 * GB,
            "bytes",
            "instant",
            "cluster",
            _ATLAS_FREE,
            "Documented as 0.5 GB; writes are refused once it is exceeded.",
        ),
        Quota("connections", 500, "connections", "instant", "cluster", _ATLAS_FREE),
        Quota(
            "operations-per-second",
            100,
            "operations",
            "second",
            "cluster",
            _ATLAS_FREE,
            "Operations beyond the rate are throttled.",
        ),
        Quota("data-transfer-in", 10 * GB, "bytes", "rolling-7-days", "cluster", _ATLAS_FREE),
        Quota("data-transfer-out", 10 * GB, "bytes", "rolling-7-days", "cluster", _ATLAS_FREE),
        Quota("databases", 100, "databases", "instant", "cluster", _ATLAS_FREE),
        Quota("collections", 500, "collections", "instant", "cluster", _ATLAS_FREE),
        Quota(
            "search-indexes",
            3,
            "indexes",
            "instant",
            "cluster",
            _ATLAS_SEARCH,
            "Atlas Search and Vector Search indexes combined.",
        ),
    ),
    docs=_ATLAS_FREE,
    category="document",
    engine="mongodb",
)

MOTHERDUCK = _profile(
    provider_id="motherduck",
    supplier="MotherDuck",
    service="MotherDuck serverless DuckDB",
    plan="Lite",
    capabilities={
        Capability.RELATIONAL_SQL: Evidence.DOCUMENTED,
        Capability.TRANSACTIONS: Evidence.DOCUMENTED,
        Capability.COLUMNAR_ANALYTICS: Evidence.DOCUMENTED,
        Capability.JSON_DOCUMENTS: Evidence.DOCUMENTED,
        Capability.VECTOR_STORAGE: Evidence.DOCUMENTED,
        Capability.VECTOR_SIMILARITY: Evidence.DOCUMENTED,
        Capability.HYBRID_EXECUTION: Evidence.DOCUMENTED,
        Capability.ICEBERG_TABLES: Evidence.DOCUMENTED,
        Capability.DUCKLAKE_TABLES: Evidence.DOCUMENTED,
        Capability.DOCUMENT_STORE: Evidence.UNSUPPORTED,
    },
    quotas=(
        Quota(
            "storage",
            10 * GB,
            "bytes",
            "month-average",
            "organization",
            _MOTHERDUCK_PRICING,
            "10 GB included on Lite.",
        ),
        Quota(
            "compute",
            10,
            "cu-hours",
            "month",
            "organization",
            _MOTHERDUCK_BILLING,
            "10 Compute Unit hours of Pulse per month.",
        ),
        Quota("users", 3, "users", "instant", "organization", _MOTHERDUCK_BILLING),
        Quota("service-accounts", 2, "accounts", "instant", "organization", _MOTHERDUCK_BILLING),
    ),
    docs=_MOTHERDUCK_PRICING,
    category="analytical",
    engine="duckdb",
)

BIGQUERY = _profile(
    provider_id="bigquery",
    supplier="Google Cloud",
    service="BigQuery",
    plan="BigQuery Sandbox",
    # Full-text search is the SEARCH function. The Sandbox refuses DML, so multi-statement
    # transactions are unsupported; BigLake Iceberg tables need billing.
    capabilities={
        Capability.RELATIONAL_SQL: Evidence.DOCUMENTED,
        Capability.COLUMNAR_ANALYTICS: Evidence.DOCUMENTED,
        Capability.JSON_DOCUMENTS: Evidence.DOCUMENTED,
        Capability.FULL_TEXT_SEARCH: Evidence.DOCUMENTED,
        Capability.TRANSACTIONS: Evidence.UNSUPPORTED,
        Capability.ICEBERG_TABLES: Evidence.UNSUPPORTED,
        Capability.DOCUMENT_STORE: Evidence.UNSUPPORTED,
    },
    quotas=(
        Quota(
            "storage-lifetime",
            10 * GIB,
            "bytes",
            "lifetime",
            "project",
            _BIGQUERY_SANDBOX,
            "A lifetime Sandbox allowance: deleting or expiring data does not refund it.",
        ),
        Quota(
            "query-bytes",
            1 << 40,
            "bytes",
            "month",
            "project",
            _BIGQUERY_SANDBOX,
            "1 TiB of processed query data per month; at least 10 MiB per table per query.",
        ),
    ),
    docs=_BIGQUERY_SANDBOX,
    category="analytical",
    engine="bigquery",
)

FIRESTORE = _profile(
    provider_id="firestore",
    supplier="Google Cloud",
    service="Firestore Native database",
    plan="Free quota, Standard edition",
    # Change streams are Firestore's real-time listeners.
    capabilities={
        Capability.DOCUMENT_STORE: Evidence.DOCUMENTED,
        Capability.JSON_DOCUMENTS: Evidence.DOCUMENTED,
        Capability.TRANSACTIONS: Evidence.DOCUMENTED,
        Capability.CHANGE_STREAMS: Evidence.DOCUMENTED,
        Capability.RELATIONAL_SQL: Evidence.UNSUPPORTED,
        Capability.FULL_TEXT_SEARCH: Evidence.UNSUPPORTED,
    },
    quotas=(
        Quota(
            "storage",
            1 * GIB,
            "bytes",
            "instant",
            "database",
            _FIRESTORE_PRICING,
            "Documents plus index entries.",
        ),
        Quota(
            "document-reads",
            50_000,
            "operations",
            "day-pacific",
            "project",
            _FIRESTORE_PRICING,
            "Resets at midnight Pacific time; every query costs at least one read.",
        ),
        Quota(
            "document-writes",
            20_000,
            "operations",
            "day-pacific",
            "project",
            _FIRESTORE_PRICING,
            "Resets at midnight Pacific time.",
        ),
        Quota(
            "document-deletes",
            20_000,
            "operations",
            "day-pacific",
            "project",
            _FIRESTORE_PRICING,
            "Resets at midnight Pacific time.",
        ),
        Quota("outbound-transfer", 10 * GIB, "bytes", "month", "project", _FIRESTORE_PRICING),
    ),
    docs=_FIRESTORE_PRICING,
    category="document",
    engine="firestore",
)

PROFILES: Mapping[str, Provider] = MappingProxyType(
    {
        item.provider_id: item
        for item in (
            CLOUDFLARE_R2,
            NEON,
            TIDB_STARTER,
            MONGODB_ATLAS,
            MOTHERDUCK,
            BIGQUERY,
            FIRESTORE,
        )
    }
)
"""Every documented profile, keyed by provider ID."""


def drift(item: Provider) -> list[str]:
    """Describe every public fact in which a deployment's provider departs from its profile.

    The supplier, category, engine, quotas and capabilities must agree, except that a
    ``documented`` capability may be ``verified``; the service and plan must equal the
    documented ones or extend them after a space. An empty list means no drift. A provider ID
    without a profile raises :class:`KeyError` naming the documented ones.
    """
    try:
        profile = PROFILES[item.provider_id]
    except KeyError:
        known = ", ".join(PROFILES)
        raise KeyError(f"No documented profile for {item.provider_id!r}; known: {known}.") from None
    name = item.provider_id
    found: list[str] = []
    for field in ("supplier", "category", "engine"):
        actual, expected = getattr(item, field), getattr(profile, field)
        if actual != expected:
            found.append(f"{name} {field} is {actual!r}; documented: {expected!r}.")
    for field in ("service", "plan"):
        actual, expected = getattr(item, field), getattr(profile, field)
        if actual != expected and not actual.startswith(f"{expected} "):
            found.append(f"{name} {field} {actual!r} does not extend the documented {expected!r}.")
    for capability in Capability:
        evidence, documented = item.evidence(capability), profile.evidence(capability)
        public = Evidence.DOCUMENTED if evidence == Evidence.VERIFIED else evidence
        if public != documented:
            found.append(
                f"{name} {capability.value} is {evidence.value}; documented: {documented.value}."
            )
    if item.quotas != profile.quotas:
        actual_quotas = {quota.metric: quota for quota in item.quotas}
        expected_quotas = {quota.metric: quota for quota in profile.quotas}
        differing = sorted(
            metric
            for metric in actual_quotas.keys() | expected_quotas.keys()
            if actual_quotas.get(metric) != expected_quotas.get(metric)
        )
        listed = ", ".join(differing) or "their order"
        found.append(f"{name} quotas differ from the documented ones: {listed}.")
    return found
