"""Documented provider profiles: public vendor facts only, and a deployment's drift from them."""

from __future__ import annotations

import dataclasses
import subprocess
import sys
from types import MappingProxyType
from typing import Any, cast

import pytest
from data_platform_core.config import providers as core
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors.providers import documented, registry
from data_platform_connectors.providers.documented import NEON, PROFILES, TIDB_STARTER, drift

DOCUMENTED_IDS = [
    "cloudflare-r2",
    "neon",
    "tidb-starter",
    "mongodb-atlas",
    "motherduck",
    "bigquery",
    "firestore",
]


@pytest.fixture
def empty_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing registered and no loaders; the registry is restored after the test."""
    monkeypatch.setattr(registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(registry, "_registered", {})


def test_profiles_are_keyed_by_provider_id_in_a_fixed_order() -> None:
    assert list(PROFILES) == DOCUMENTED_IDS
    assert all(name == item.provider_id for name, item in PROFILES.items())
    constants = (
        documented.CLOUDFLARE_R2,
        documented.NEON,
        documented.TIDB_STARTER,
        documented.MONGODB_ATLAS,
        documented.MOTHERDUCK,
        documented.BIGQUERY,
        documented.FIRESTORE,
    )
    assert [PROFILES[item.provider_id] for item in constants] == list(constants)


@pytest.mark.parametrize("name", DOCUMENTED_IDS)
def test_a_profile_leaves_every_deployment_field_empty(name: str) -> None:
    item = PROFILES[name]
    assert type(item) is core.Provider
    assert item.env_file is None
    assert item.spending_guard == ""
    assert item.auth == ""
    assert item.credential_references == ()
    assert item.status is core.ProviderStatus.INACTIVE
    assert set(item.capabilities.values()) <= {core.Evidence.DOCUMENTED, core.Evidence.UNSUPPORTED}
    assert core.Evidence.DOCUMENTED in item.capabilities.values()


@pytest.mark.parametrize("name", DOCUMENTED_IDS)
def test_every_quota_and_the_docs_cite_a_vendor_page(name: str) -> None:
    item = PROFILES[name]
    assert item.quotas
    assert item.docs in {quota.source for quota in item.quotas}
    for quota in item.quotas:
        assert quota.source.startswith("https://")
        assert quota.limit > 0
    assert len({quota.metric for quota in item.quotas}) == len(item.quotas)


def test_profiles_name_no_deployment() -> None:
    """No settings file, resource name, location, account or billing decision of a deployment."""
    text = repr(list(PROFILES.values()))
    for needle in (
        ".env",
        "dpl",
        "data_platform",
        "data-platform",
        "@",
        "(default)",
        "location",
        "$0 monthly",
        "billing account",
        "billing state",
    ):
        assert needle not in text, needle
    assert all(item.docs.startswith("https://") for item in PROFILES.values())


def test_profiles_are_read_only() -> None:
    assert isinstance(PROFILES, MappingProxyType)
    with pytest.raises(TypeError):
        cast(Any, PROFILES)["example"] = NEON
    for item in PROFILES.values():
        assert isinstance(item.capabilities, MappingProxyType)
        with pytest.raises(TypeError):
            cast(Any, item.capabilities)[core.Capability.EVENT_BROKER] = core.Evidence.DOCUMENTED
    with pytest.raises(dataclasses.FrozenInstanceError):
        cast(Any, NEON).plan = "Other"


def test_importing_the_profiles_registers_nothing() -> None:
    script = (
        "from data_platform_connectors.providers import documented, registry\n"
        "assert len(documented.PROFILES) == 7\n"
        "assert len(registry.PROVIDERS) == 0, registry.PROVIDERS\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.usefixtures("empty_registry")
def test_profiles_registered_as_they_are_offer_nothing() -> None:
    """A profile is inactive until a deployment sets its own status."""
    registry.install_providers(PROFILES)
    for capability in core.Capability:
        assert registry.providers_for(capability) == []
    with pytest.raises(core.UnsupportedCapabilityError, match="the provider is inactive"):
        registry.provider("neon").require(core.Capability.RELATIONAL_SQL)
    assessments = registry.assess([])
    assert [item.provider_id for item in assessments] == [
        item.provider_id for item in PROFILES.values() for _ in item.quotas
    ]


def test_a_deployment_built_from_a_profile_does_not_drift() -> None:
    deployed = dataclasses.replace(
        NEON,
        service=f"{NEON.service} (project example-project)",
        plan=f"{NEON.plan} (example details)",
        env_file=".env.example",
        capabilities={
            **NEON.capabilities,
            core.Capability.RELATIONAL_SQL: core.Evidence.VERIFIED,
            core.Capability.TRANSACTIONS: core.Evidence.VERIFIED,
        },
        spending_guard="Example guard.",
        docs="docs/example.md",
        status=core.ProviderStatus.OPERATIONAL,
        auth="Example authentication",
        credential_references=("EXAMPLE_DATABASE_URL",),
    )
    assert drift(deployed) == []
    for item in PROFILES.values():
        assert drift(item) == []


TIDB = TIDB_STARTER.provider_id
CAPABILITIES = dict(TIDB_STARTER.capabilities)
QUOTAS = TIDB_STARTER.quotas
DRIFT_CASES: list[tuple[str, dict[str, Any], str]] = [
    ("supplier", {"supplier": "Example"}, f"{TIDB} supplier is 'Example'; documented: 'PingCAP'."),
    (
        "category",
        {"category": "analytical"},
        f"{TIDB} category is 'analytical'; documented: 'relational'.",
    ),
    ("engine", {"engine": "mysql"}, f"{TIDB} engine is 'mysql'; documented: 'tidb'."),
    (
        "service",
        {"service": "TiDB Cloud"},
        f"{TIDB} service 'TiDB Cloud' does not extend the documented "
        "'TiDB Cloud Starter (MySQL-compatible, distributed)'.",
    ),
    (
        "plan without a space",
        {"plan": "Starter2"},
        f"{TIDB} plan 'Starter2' does not extend the documented 'Starter'.",
    ),
    (
        "capability missing",
        {
            "capabilities": {
                key: value
                for key, value in CAPABILITIES.items()
                if key is not core.Capability.COLUMNAR_ANALYTICS
            }
        },
        f"{TIDB} columnar-analytics is unknown; documented: documented.",
    ),
    (
        "capability added",
        {"capabilities": {**CAPABILITIES, core.Capability.DOCUMENT_STORE: core.Evidence.VERIFIED}},
        f"{TIDB} document-store is verified; documented: unknown.",
    ),
    (
        "capability unsupported",
        {
            "capabilities": {
                **CAPABILITIES,
                core.Capability.RELATIONAL_SQL: core.Evidence.UNSUPPORTED,
            }
        },
        f"{TIDB} relational-sql is unsupported; documented: documented.",
    ),
    (
        "quota changed",
        {"quotas": (*QUOTAS[:2], dataclasses.replace(QUOTAS[2], limit=1), QUOTAS[3])},
        f"{TIDB} quotas differ from the documented ones: request-units.",
    ),
    (
        "quota note changed",
        {"quotas": (dataclasses.replace(QUOTAS[0], note=""), *QUOTAS[1:])},
        f"{TIDB} quotas differ from the documented ones: row-storage.",
    ),
    (
        "quota missing",
        {"quotas": QUOTAS[:3]},
        f"{TIDB} quotas differ from the documented ones: connections.",
    ),
    (
        "quotas reordered",
        {"quotas": QUOTAS[::-1]},
        f"{TIDB} quotas differ from the documented ones: their order.",
    ),
]


@pytest.mark.parametrize(
    ("changes", "message"),
    [(changes, message) for _, changes, message in DRIFT_CASES],
    ids=[name for name, _, _ in DRIFT_CASES],
)
def test_drift_names_each_public_fact_that_differs(changes: dict[str, Any], message: str) -> None:
    assert drift(dataclasses.replace(TIDB_STARTER, **changes)) == [message]


def test_drift_lists_every_difference_in_order() -> None:
    deployed = dataclasses.replace(TIDB_STARTER, supplier="Example", plan="Other", quotas=())
    assert drift(deployed) == [
        f"{TIDB} supplier is 'Example'; documented: 'PingCAP'.",
        f"{TIDB} plan 'Other' does not extend the documented 'Starter'.",
        f"{TIDB} quotas differ from the documented ones: "
        "columnar-storage, connections, request-units, row-storage.",
    ]


def test_drift_needs_a_documented_profile() -> None:
    with pytest.raises(KeyError) as error:
        drift(dataclasses.replace(NEON, provider_id="example-sql"))
    assert error.value.args == (
        "No documented profile for 'example-sql'; known: cloudflare-r2, neon, tidb-starter, "
        "mongodb-atlas, motherduck, bigquery, firestore.",
    )
