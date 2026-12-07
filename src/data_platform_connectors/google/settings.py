"""Google Cloud settings: identifiers and policy only, never credentials.

Names (``.env.gcp``; the process environment overrides the file):

* ``GOOGLE_CLOUD_PROJECT``, ``GOOGLE_CLOUD_PROJECT_NUMBER`` - the one project every client
  is pointed at explicitly (the project an ADC login happens to carry is never used);
* ``GCP_AUTH_MODE`` - ``adc`` (Application Default Credentials: a ``gcloud auth
  application-default login`` user locally, or the short-lived federated credential that
  ``google-github-actions/auth`` writes in CI) or ``workload-identity`` (CI only: refuses any
  credential that is not a Workload Identity Federation credential);
* ``GCP_WORKLOAD_IDENTITY_PROVIDER``, ``GCP_SERVICE_ACCOUNT`` - the federation identifiers
  GitHub Actions uses; checked for consistency with the project, never used locally;
* ``BIGQUERY_DATASET``, ``BIGQUERY_LOCATION``, ``BIGQUERY_MODE`` (``sandbox`` or
  ``standard``), ``BIGQUERY_MAX_BYTES_BILLED`` (a hard per-query ceiling);
* ``FIRESTORE_DATABASE``, ``FIRESTORE_LOCATION``;
* ``GCS_BUCKET``, ``GCS_LOCATION``, ``BIGLAKE_CATALOG``, ``PUBSUB_TOPIC`` - future services,
  reported as inactive and never contacted;
* ``GCP_ALLOW_BILLING`` - ``false`` (default) or ``true``. An *application policy*: it makes
  the platform refuse hosted work when the project's billing is found enabled. It is not a
  Google Cloud spending limit and changes nothing in the project.

Each command loads only the names its service needs. Service account keys and access tokens
never belong in these files: credentials come from Application Default Credentials, and
:func:`credential_like_names` reports any credential-looking name found in ``.env.gcp``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from data_platform_core.config.environment import ResolvedSettings, load_settings, present_names
from data_platform_core.config.errors import ConfigurationError

PROVIDER_FILE = "gcp"

PROJECT = "GOOGLE_CLOUD_PROJECT"
PROJECT_NUMBER = "GOOGLE_CLOUD_PROJECT_NUMBER"
AUTH_MODE = "GCP_AUTH_MODE"
ALLOW_BILLING = "GCP_ALLOW_BILLING"
WORKLOAD_IDENTITY_PROVIDER = "GCP_WORKLOAD_IDENTITY_PROVIDER"
SERVICE_ACCOUNT = "GCP_SERVICE_ACCOUNT"
BIGQUERY_DATASET = "BIGQUERY_DATASET"
BIGQUERY_LOCATION = "BIGQUERY_LOCATION"
BIGQUERY_MODE = "BIGQUERY_MODE"
BIGQUERY_MAX_BYTES_BILLED = "BIGQUERY_MAX_BYTES_BILLED"
FIRESTORE_DATABASE = "FIRESTORE_DATABASE"
FIRESTORE_LOCATION = "FIRESTORE_LOCATION"
GCS_BUCKET = "GCS_BUCKET"
GCS_LOCATION = "GCS_LOCATION"
BIGLAKE_CATALOG = "BIGLAKE_CATALOG"
PUBSUB_TOPIC = "PUBSUB_TOPIC"

PROJECT_NAMES = (PROJECT, PROJECT_NUMBER, AUTH_MODE, ALLOW_BILLING)
FEDERATION_NAMES = (WORKLOAD_IDENTITY_PROVIDER, SERVICE_ACCOUNT)
BIGQUERY_NAMES = (BIGQUERY_DATASET, BIGQUERY_LOCATION, BIGQUERY_MODE, BIGQUERY_MAX_BYTES_BILLED)
FIRESTORE_NAMES = (FIRESTORE_DATABASE, FIRESTORE_LOCATION)
INACTIVE_NAMES = (GCS_BUCKET, GCS_LOCATION, BIGLAKE_CATALOG, PUBSUB_TOPIC)
ALL_NAMES = (*PROJECT_NAMES, *FEDERATION_NAMES, *BIGQUERY_NAMES, *FIRESTORE_NAMES, *INACTIVE_NAMES)

AUTH_MODES = frozenset({"adc", "workload-identity"})
BIGQUERY_MODES = frozenset({"sandbox", "standard"})
DEFAULT_MAX_BYTES_BILLED = 10 * 1024 * 1024  # 10 MiB: the minimum BigQuery bills per table.
MAX_BYTES_CEILING = 1 << 40  # 1 TiB, the free monthly query allowance; never a sane per-query cap.
DEFAULT_DATABASE = "(default)"

_PROJECT = re.compile(r"[a-z][a-z0-9-]{4,28}[a-z0-9]")
_NUMBER = re.compile(r"[1-9][0-9]{5,19}")
_PROVIDER = re.compile(
    r"projects/(?P<number>[1-9][0-9]{5,19})/locations/global/"
    r"workloadIdentityPools/(?P<pool>[a-z0-9-]{4,32})/providers/(?P<provider>[a-z0-9-]{4,32})"
)
_SERVICE_ACCOUNT = re.compile(
    r"(?P<name>[a-z][a-z0-9-]{4,28}[a-z0-9])@(?P<project>[a-z][a-z0-9-]{4,28}[a-z0-9])"
    r"\.iam\.gserviceaccount\.com"
)
_DATASET = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,1023}")
_LOCATION = re.compile(r"EU|US|[a-z]+-[a-z]+[0-9]{1,2}")
_FIRESTORE_DATABASE = re.compile(r"\(default\)|[a-z][a-z0-9-]{2,61}[a-z0-9]")
_FIRESTORE_LOCATION = re.compile(r"[a-z]+[0-9]{1,2}|[a-z]+-[a-z]+[0-9]{1,2}")
_BUCKET = re.compile(r"[a-z0-9][a-z0-9_.-]{1,61}[a-z0-9]")
_CATALOG = re.compile(r"[A-Za-z0-9_-]{1,64}")
_TOPIC = re.compile(r"[A-Za-z][A-Za-z0-9._~%+-]{2,254}")
# Names that suggest credential material; credentials must come from ADC instead.
_CREDENTIAL_LIKE = re.compile(
    r"(PRIVATE|_KEY$|_KEY_|TOKEN|SECRET|PASSWORD|CREDENTIALS|KEYFILE|KEY_FILE)"
)


def _parse_bool(value: str | None, default: bool) -> bool | None:
    """``true``/``false`` (any case); ``None`` for anything else."""
    if value is None:
        return default
    lowered = value.strip().lower()
    if lowered in {"true", "false"}:
        return lowered == "true"
    return None


def _sources(resolved: ResolvedSettings, names: tuple[str, ...]) -> dict[str, str]:
    return {name: label for name in names if (label := resolved.source(name)) is not None}


@dataclass(frozen=True, slots=True)
class GcpProject:
    """The project every Google Cloud client is pointed at, and the billing policy."""

    project_id: str
    project_number: str
    auth_mode: str
    allow_billing: bool
    sources: Mapping[str, str] = field(repr=False, default_factory=dict)

    def describe(self) -> dict[str, object]:
        return {
            "project": self.project_id,
            "project_number": self.project_number,
            "auth_mode": self.auth_mode,
            "allow_billing": self.allow_billing,
            "allow_billing_note": "application policy, not a Google Cloud spending limit",
        }


@dataclass(frozen=True, slots=True)
class FederationSettings:
    """Workload Identity Federation identifiers used by GitHub Actions."""

    provider: str
    pool: str
    provider_id: str
    service_account: str

    def describe(self) -> dict[str, object]:
        return {"provider": self.provider, "service_account": self.service_account}


@dataclass(frozen=True, slots=True)
class BigQuerySettings:
    """One dataset in one location, with a per-query byte ceiling."""

    project: GcpProject
    dataset: str
    location: str
    mode: str
    max_bytes_billed: int
    sources: Mapping[str, str] = field(repr=False, default_factory=dict)

    @property
    def sandbox(self) -> bool:
        return self.mode == "sandbox"

    @property
    def dataset_ref(self) -> str:
        return f"{self.project.project_id}.{self.dataset}"

    def describe(self) -> dict[str, object]:
        return {
            **self.project.describe(),
            "dataset": self.dataset,
            "location": self.location,
            "mode": self.mode,
            "max_bytes_billed": self.max_bytes_billed,
            "sources": {**self.project.sources, **self.sources},
        }


@dataclass(frozen=True, slots=True)
class FirestoreSettings:
    """One Firestore Native database."""

    project: GcpProject
    database: str
    location: str
    sources: Mapping[str, str] = field(repr=False, default_factory=dict)

    def describe(self) -> dict[str, object]:
        return {
            **self.project.describe(),
            "database": self.database,
            "location": self.location,
            "sources": {**self.project.sources, **self.sources},
        }


@dataclass(frozen=True, slots=True)
class InactiveServices:
    """Future services: configuration is validated and reported, never used."""

    gcs_bucket: str | None
    gcs_location: str | None
    biglake_catalog: str | None
    pubsub_topic: str | None

    def describe(self) -> dict[str, object]:
        return {
            "gcs": {
                "status": "inactive",
                "bucket": self.gcs_bucket,
                "location": self.gcs_location,
            },
            "biglake": {"status": "inactive", "catalog": self.biglake_catalog},
            "pubsub": {"status": "inactive", "topic": self.pubsub_topic},
        }


def _project(resolved: ResolvedSettings, missing: list[str], invalid: list[str]) -> GcpProject:
    project_id = resolved.get(PROJECT)
    if project_id is None:
        missing.append(PROJECT)
    elif not _PROJECT.fullmatch(project_id):
        invalid.append(PROJECT)
    number = resolved.get(PROJECT_NUMBER)
    if number is None:
        missing.append(PROJECT_NUMBER)
    elif not _NUMBER.fullmatch(number):
        invalid.append(PROJECT_NUMBER)
    auth_mode = (resolved.get(AUTH_MODE) or "adc").strip().lower()
    if auth_mode not in AUTH_MODES:
        invalid.append(AUTH_MODE)
    allow_billing = _parse_bool(resolved.get(ALLOW_BILLING), False)
    if allow_billing is None:
        invalid.append(ALLOW_BILLING)
    return GcpProject(
        project_id or "",
        number or "",
        auth_mode,
        bool(allow_billing),
        _sources(resolved, PROJECT_NAMES),
    )


def _raise(message: str, missing: list[str], invalid: list[str]) -> None:
    if missing or invalid:
        raise ConfigurationError(
            message,
            missing=tuple(dict.fromkeys(missing)),
            invalid=tuple(dict.fromkeys(invalid)),
        )


def _load(
    names: tuple[str, ...], environ: Mapping[str, str] | None, root: Path | None
) -> ResolvedSettings:
    return load_settings(names, providers=(PROVIDER_FILE,), environ=environ, root=root)


def resolve_project(
    *, environ: Mapping[str, str] | None = None, root: Path | None = None
) -> GcpProject:
    """The project identity and billing policy alone."""
    resolved = _load(PROJECT_NAMES, environ, root)
    missing: list[str] = []
    invalid: list[str] = []
    project = _project(resolved, missing, invalid)
    _raise("Google Cloud project settings are incomplete or invalid.", missing, invalid)
    return project


def resolve_federation(
    *, environ: Mapping[str, str] | None = None, root: Path | None = None
) -> FederationSettings:
    """Federation identifiers, checked against the project's ID and number."""
    resolved = _load((*PROJECT_NAMES, *FEDERATION_NAMES), environ, root)
    missing: list[str] = []
    invalid: list[str] = []
    project = _project(resolved, missing, invalid)
    provider = resolved.get(WORKLOAD_IDENTITY_PROVIDER)
    service_account = resolved.get(SERVICE_ACCOUNT)
    provider_match = None if provider is None else _PROVIDER.fullmatch(provider)
    account_match = None if service_account is None else _SERVICE_ACCOUNT.fullmatch(service_account)
    if provider is None:
        missing.append(WORKLOAD_IDENTITY_PROVIDER)
    elif provider_match is None:
        invalid.append(WORKLOAD_IDENTITY_PROVIDER)
    elif project.project_number and provider_match["number"] != project.project_number:
        # A provider in another project would federate into the wrong place.
        invalid.extend((WORKLOAD_IDENTITY_PROVIDER, PROJECT_NUMBER))
    if service_account is None:
        missing.append(SERVICE_ACCOUNT)
    elif account_match is None:
        invalid.append(SERVICE_ACCOUNT)
    elif project.project_id and account_match["project"] != project.project_id:
        invalid.extend((SERVICE_ACCOUNT, PROJECT))
    _raise("Workload Identity Federation settings are incomplete or conflicting.", missing, invalid)
    assert provider_match is not None and service_account is not None and provider is not None
    return FederationSettings(
        provider, provider_match["pool"], provider_match["provider"], service_account
    )


def resolve_bigquery(
    *, environ: Mapping[str, str] | None = None, root: Path | None = None
) -> BigQuerySettings:
    """Project plus the BigQuery dataset, location, mode and byte ceiling."""
    resolved = _load((*PROJECT_NAMES, *BIGQUERY_NAMES), environ, root)
    missing: list[str] = []
    invalid: list[str] = []
    project = _project(resolved, missing, invalid)
    dataset = resolved.get(BIGQUERY_DATASET)
    if dataset is None:
        missing.append(BIGQUERY_DATASET)
    elif not _DATASET.fullmatch(dataset):
        invalid.append(BIGQUERY_DATASET)
    location = resolved.get(BIGQUERY_LOCATION)
    if location is None:
        missing.append(BIGQUERY_LOCATION)
    elif not _LOCATION.fullmatch(location):
        invalid.append(BIGQUERY_LOCATION)
    mode = (resolved.get(BIGQUERY_MODE) or "sandbox").strip().lower()
    if mode not in BIGQUERY_MODES:
        invalid.append(BIGQUERY_MODE)
    elif mode == "standard" and not project.allow_billing:
        # Standard BigQuery needs billing, which the policy forbids: refuse the conflict.
        invalid.extend((BIGQUERY_MODE, ALLOW_BILLING))
    raw_bytes = resolved.get(BIGQUERY_MAX_BYTES_BILLED)
    max_bytes = DEFAULT_MAX_BYTES_BILLED
    if raw_bytes is not None:
        if raw_bytes.isdigit() and 0 < int(raw_bytes) <= MAX_BYTES_CEILING:
            max_bytes = int(raw_bytes)
        else:
            invalid.append(BIGQUERY_MAX_BYTES_BILLED)
    _raise("BigQuery settings are incomplete, invalid or conflicting.", missing, invalid)
    assert dataset is not None and location is not None
    return BigQuerySettings(
        project, dataset, location, mode, max_bytes, _sources(resolved, BIGQUERY_NAMES)
    )


def resolve_firestore(
    *, environ: Mapping[str, str] | None = None, root: Path | None = None
) -> FirestoreSettings:
    """Project plus the Firestore database and its location."""
    resolved = _load((*PROJECT_NAMES, *FIRESTORE_NAMES), environ, root)
    missing: list[str] = []
    invalid: list[str] = []
    project = _project(resolved, missing, invalid)
    database = resolved.get(FIRESTORE_DATABASE) or DEFAULT_DATABASE
    if not _FIRESTORE_DATABASE.fullmatch(database):
        invalid.append(FIRESTORE_DATABASE)
    location = resolved.get(FIRESTORE_LOCATION)
    if location is None:
        missing.append(FIRESTORE_LOCATION)
    elif not _FIRESTORE_LOCATION.fullmatch(location):
        invalid.append(FIRESTORE_LOCATION)
    _raise("Firestore settings are incomplete or invalid.", missing, invalid)
    assert location is not None
    return FirestoreSettings(project, database, location, _sources(resolved, FIRESTORE_NAMES))


def resolve_inactive(
    *, environ: Mapping[str, str] | None = None, root: Path | None = None
) -> InactiveServices:
    """Future-service settings, validated so a typo surfaces before activation."""
    resolved = _load(INACTIVE_NAMES, environ, root)
    invalid: list[str] = []
    checks = (
        (GCS_BUCKET, _BUCKET),
        (GCS_LOCATION, _LOCATION),
        (BIGLAKE_CATALOG, _CATALOG),
        (PUBSUB_TOPIC, _TOPIC),
    )
    for name, pattern in checks:
        value = resolved.get(name)
        if value is not None and not pattern.fullmatch(value):
            invalid.append(name)
    topic = resolved.get(PUBSUB_TOPIC)
    if topic is not None and topic.lower().startswith("goog"):
        invalid.append(PUBSUB_TOPIC)  # Reserved by Pub/Sub.
    _raise("Inactive Google Cloud service settings are invalid.", [], invalid)
    return InactiveServices(
        resolved.get(GCS_BUCKET),
        resolved.get(GCS_LOCATION),
        resolved.get(BIGLAKE_CATALOG),
        resolved.get(PUBSUB_TOPIC),
    )


def credential_like_names(root: Path | None) -> list[str]:
    """Names in ``.env.gcp`` that look like credential material (names only, no values).

    Google credentials come from Application Default Credentials; a key, token or
    credentials-file setting in the provider file is a policy violation to remove.
    """
    if root is None:
        return []
    found = present_names(root, (PROVIDER_FILE,)).get(f".env.{PROVIDER_FILE}", ())
    return sorted(name for name in found if _CREDENTIAL_LIKE.search(name))
