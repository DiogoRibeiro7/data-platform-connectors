"""Least-privilege object-storage roles resolved from canonical setting names.

Each operation asks for one :class:`StorageRole`. A role names its own bucket, endpoint
and key-pair settings, so the raw mirror reader, the curated reader and the curated
publisher never share credentials by accident:

=====================  ==========================  =====================================
Role                   Location settings            Credential settings (first match)
=====================  ==========================  =====================================
``raw-mirror-read``    ``DPL_MIRROR_BUCKET``,       ``DPL_MIRROR_ACCESS_KEY_ID`` /
                       ``DPL_MIRROR_ENDPOINT``      ``DPL_MIRROR_SECRET_ACCESS_KEY``
``curated-read``       ``DPL_CURATED_BUCKET``,      ``DPL_CURATED_READ_ACCESS_KEY_ID`` /
                       ``DPL_CURATED_ENDPOINT``     ``..._SECRET_ACCESS_KEY``, then the
                                                    publisher pair (not least privilege)
``curated-publish``    as ``curated-read``          ``DPL_CURATED_ACCESS_KEY_ID`` /
                                                    ``DPL_CURATED_SECRET_ACCESS_KEY``
=====================  ==========================  =====================================

``R2_ACCOUNT_ID`` derives an endpoint when none is set. Backward compatibility, each
reported in :meth:`ObjectStoreSettings.describe` under ``legacy_settings``:

* ``DPL_S3_BUCKET`` / ``DPL_S3_ENDPOINT_URL`` locate the curated archive when the canonical
  names are unset (callers may disallow this);
* ``AWS_ACCESS_KEY_ID`` / ``AWS_SECRET_ACCESS_KEY`` are honoured only from the *process*
  environment, never from files, only when the caller allows it, and never together with
  ``AWS_SESSION_TOKEN``.

A half-configured key pair is an error rather than a reason to try the next pair, so a
typo can never silently switch an operation to broader credentials. Validation happens
before any client is constructed and errors name settings, never values.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from data_platform_core.config.environment import PROCESS, load_settings
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.secrets import Secret

from data_platform_connectors.object_storage import r2 as cloudflare
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_connectors.object_storage.selection import S3Storage, StorageConfigurationError

ACCOUNT_ID = "R2_ACCOUNT_ID"
LEGACY_ACCESS_KEY_ID = "AWS_ACCESS_KEY_ID"
LEGACY_SECRET_ACCESS_KEY = "AWS_SECRET_ACCESS_KEY"
LEGACY_SESSION_TOKEN = "AWS_SESSION_TOKEN"
CURATED_PREFIX = "research/curated"
PROVIDER_FILES = ("r2",)
ARGUMENT = "command-line argument"
DERIVED = f"derived from {ACCOUNT_ID}"


class StorageRole(StrEnum):
    """An operation's storage permission, from narrowest to broadest use."""

    RAW_MIRROR_READ = "raw-mirror-read"
    CURATED_READ = "curated-read"
    CURATED_PUBLISH = "curated-publish"


@dataclass(frozen=True, slots=True)
class CredentialPair:
    """Names of one access-key pair and whether it is the narrowest grant for its role."""

    access_key_id: str
    secret_access_key: str
    least_privilege: bool

    @property
    def names(self) -> tuple[str, str]:
        return (self.access_key_id, self.secret_access_key)


@dataclass(frozen=True, slots=True)
class RoleSpec:
    """Setting names and fixed properties of a storage role."""

    role: StorageRole
    purpose: str
    bucket: str
    endpoint: str
    credentials: tuple[CredentialPair, ...]
    key_prefix: str
    writes: bool
    legacy_bucket: str | None = None
    legacy_endpoint: str | None = None

    def required_names(self) -> tuple[str, ...]:
        """Canonical names that fully configure the role (endpoint or R2_ACCOUNT_ID)."""
        return (self.bucket, self.endpoint, *self.credentials[0].names)

    def all_names(self) -> tuple[str, ...]:
        """Every file or process setting this role may read (legacy AWS_* excluded)."""
        names = [self.bucket, self.endpoint, ACCOUNT_ID]
        names += [name for name in (self.legacy_bucket, self.legacy_endpoint) if name]
        for pair in self.credentials:
            names += pair.names
        return tuple(dict.fromkeys(names))


_MIRROR = CredentialPair("DPL_MIRROR_ACCESS_KEY_ID", "DPL_MIRROR_SECRET_ACCESS_KEY", True)
_CURATED_READER = CredentialPair(
    "DPL_CURATED_READ_ACCESS_KEY_ID", "DPL_CURATED_READ_SECRET_ACCESS_KEY", True
)
_CURATED_PUBLISHER = CredentialPair(
    "DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY", True
)

ROLES: Mapping[StorageRole, RoleSpec] = {
    StorageRole.RAW_MIRROR_READ: RoleSpec(
        role=StorageRole.RAW_MIRROR_READ,
        purpose="Read pinned raw objects from the registry's private R2 mirror.",
        bucket="DPL_MIRROR_BUCKET",
        endpoint="DPL_MIRROR_ENDPOINT",
        credentials=(_MIRROR,),
        key_prefix="",
        writes=False,
    ),
    StorageRole.CURATED_READ: RoleSpec(
        role=StorageRole.CURATED_READ,
        purpose="Resolve published Silver/Gold Parquet from the curated research archive.",
        bucket="DPL_CURATED_BUCKET",
        endpoint="DPL_CURATED_ENDPOINT",
        credentials=(
            _CURATED_READER,
            CredentialPair(*_CURATED_PUBLISHER.names, least_privilege=False),
        ),
        key_prefix=CURATED_PREFIX,
        writes=False,
        legacy_bucket="DPL_S3_BUCKET",
        legacy_endpoint="DPL_S3_ENDPOINT_URL",
    ),
    StorageRole.CURATED_PUBLISH: RoleSpec(
        role=StorageRole.CURATED_PUBLISH,
        purpose="Publish accepted Silver/Gold Parquet and catalogues to the curated archive.",
        bucket="DPL_CURATED_BUCKET",
        endpoint="DPL_CURATED_ENDPOINT",
        credentials=(_CURATED_PUBLISHER,),
        key_prefix=CURATED_PREFIX,
        writes=True,
        legacy_bucket="DPL_S3_BUCKET",
        legacy_endpoint="DPL_S3_ENDPOINT_URL",
    ),
}


@dataclass(frozen=True, slots=True)
class ObjectStoreSettings:
    """A validated role: location, redacted credentials and where each setting came from."""

    role: StorageRole
    # The endpoint embeds the account ID; describe() shows it masked instead.
    location: S3Storage = field(repr=False)
    access_key_id: Secret = field(repr=False)
    secret_access_key: Secret = field(repr=False)
    credential_names: tuple[str, str]
    least_privilege: bool
    sources: Mapping[str, str]
    legacy_settings: tuple[str, ...] = ()
    provider: str = cloudflare.PROVIDER

    @property
    def writes(self) -> bool:
        return ROLES[self.role].writes

    def describe(self) -> dict[str, object]:
        """Return a value-free description; the endpoint's account ID is masked."""
        endpoint = self.location.endpoint_url or ""
        return {
            "role": self.role.value,
            "provider": self.provider,
            "bucket": self.location.bucket,
            "key_prefix": self.location.key_prefix,
            "endpoint": cloudflare.masked_endpoint(endpoint),
            "writes": self.writes,
            "credential_names": list(self.credential_names),
            "least_privilege": self.least_privilege,
            "legacy_settings": list(self.legacy_settings),
            "sources": dict(sorted(self.sources.items())),
        }

    def open(self) -> S3BlobStore:
        """Construct the S3-compatible adapter; the only place credentials are revealed."""
        return S3BlobStore.from_boto3(
            bucket=self.location.bucket,
            endpoint_url=self.location.endpoint_url,
            region_name=self.location.region,
            access_key_id=self.access_key_id.reveal(),
            secret_access_key=self.secret_access_key.reveal(),
            key_prefix=self.location.key_prefix,
        )


def _pick(
    candidates: tuple[tuple[str | None, str, str], ...],
) -> tuple[str | None, str | None, str | None]:
    """Return (value, name, source) of the first candidate with a value."""
    for value, name, source in candidates:
        if value:
            return value, name, source
    return None, None, None


def resolve_object_store(
    role: StorageRole,
    *,
    environ: Mapping[str, str] | None = None,
    root: Path | None = None,
    bucket: str | None = None,
    endpoint: str | None = None,
    allow_legacy_credentials: bool = True,
    allow_legacy_locations: bool = True,
) -> ObjectStoreSettings:
    """Resolve and validate one role without network access or client construction.

    ``bucket`` and ``endpoint`` are explicit command-line selections and win over every
    setting. ``root`` selects the directory with ``.env``, ``.env.r2`` and ``.env.local``;
    ``None`` reads the process environment (``environ``) only.
    """
    spec = ROLES[role]
    process = os.environ if environ is None else environ
    settings = load_settings(spec.all_names(), providers=PROVIDER_FILES, environ=process, root=root)
    missing: list[str] = []
    invalid: list[str] = []
    legacy: list[str] = []
    sources: dict[str, str] = {}

    def from_settings(name: str | None) -> tuple[str | None, str, str]:
        if name is None:
            return None, "", ""
        return settings.get(name), name, f"{name} ({settings.source(name)})"

    bucket_candidates = [(bucket, "--bucket", ARGUMENT), from_settings(spec.bucket)]
    endpoint_candidates = [(endpoint, "--endpoint", ARGUMENT), from_settings(spec.endpoint)]
    if allow_legacy_locations:
        bucket_candidates.append(from_settings(spec.legacy_bucket))
        endpoint_candidates.append(from_settings(spec.legacy_endpoint))
    account_id = settings.get(ACCOUNT_ID)
    if account_id and not cloudflare.valid_account_id(account_id):
        invalid.append(ACCOUNT_ID)
        account_id = None
    if account_id:
        derived = cloudflare.endpoint_for(account_id)
        endpoint_candidates.append(
            (derived, ACCOUNT_ID, f"{DERIVED} ({settings.source(ACCOUNT_ID)})")
        )

    bucket_value, bucket_name, bucket_source = _pick(tuple(bucket_candidates))
    endpoint_value, endpoint_name, endpoint_source = _pick(tuple(endpoint_candidates))
    if bucket_value is None:
        missing.append(spec.bucket)
    else:
        sources["bucket"] = str(bucket_source)
        if bucket_name == spec.legacy_bucket:
            legacy.append(str(bucket_name))
        if not cloudflare.valid_bucket(bucket_value):
            invalid.append(str(bucket_name))
    if endpoint_value is None:
        missing.append(spec.endpoint)
    else:
        sources["endpoint"] = str(endpoint_source)
        if endpoint_name == spec.legacy_endpoint:
            legacy.append(str(endpoint_name))
        if not cloudflare.valid_endpoint(endpoint_value):
            invalid.append(str(endpoint_name))
        elif account_id and cloudflare.account_of(endpoint_value) != account_id:
            # An explicit endpoint for another account is a misconfiguration, not a choice.
            invalid += [str(endpoint_name), ACCOUNT_ID]

    chosen: tuple[str, str, CredentialPair, str] | None = None
    for pair in spec.credentials:
        key, secret = settings.get(pair.access_key_id), settings.get(pair.secret_access_key)
        if key and secret:
            label = settings.source(pair.access_key_id)
            chosen = (key, secret, pair, f"{pair.access_key_id} ({label})")
            break
        if key or secret:
            missing.append(pair.secret_access_key if key else pair.access_key_id)
            break
    else:
        legacy_key = process.get(LEGACY_ACCESS_KEY_ID, "")
        legacy_secret = process.get(LEGACY_SECRET_ACCESS_KEY, "")
        if allow_legacy_credentials and (legacy_key or legacy_secret):
            if process.get(LEGACY_SESSION_TOKEN, ""):
                invalid.append(LEGACY_SESSION_TOKEN)
            elif legacy_key and legacy_secret:
                pair = CredentialPair(
                    LEGACY_ACCESS_KEY_ID, LEGACY_SECRET_ACCESS_KEY, least_privilege=False
                )
                chosen = (legacy_key, legacy_secret, pair, f"{LEGACY_ACCESS_KEY_ID} ({PROCESS})")
                legacy += list(pair.names)
            else:
                missing.append(LEGACY_SECRET_ACCESS_KEY if legacy_key else LEGACY_ACCESS_KEY_ID)
        else:
            missing += list(spec.credentials[0].names)
    if chosen is not None:
        key, secret, pair, label = chosen
        sources["credentials"] = label
        if not cloudflare.valid_access_key_id(key):
            invalid.append(pair.access_key_id)
        if not cloudflare.valid_secret_access_key(secret):
            invalid.append(pair.secret_access_key)

    if missing or invalid:
        raise ConfigurationError(
            f"Object storage role {role.value} is not usable.",
            missing=tuple(dict.fromkeys(missing)),
            invalid=tuple(dict.fromkeys(invalid)),
        )
    assert bucket_value is not None and endpoint_value is not None and chosen is not None
    try:
        location = S3Storage(
            bucket=bucket_value,
            endpoint_url=endpoint_value.rstrip("/"),
            region=cloudflare.REGION,
            key_prefix=spec.key_prefix,
        )
    except StorageConfigurationError:
        raise ConfigurationError(
            f"Object storage role {role.value} has an invalid location.",
            invalid=(str(bucket_name), str(endpoint_name)),
        ) from None
    key, secret, pair, _ = chosen
    return ObjectStoreSettings(
        role=role,
        location=location,
        access_key_id=Secret(key),
        secret_access_key=Secret(secret),
        credential_names=pair.names,
        least_privilege=pair.least_privilege,
        sources=sources,
        legacy_settings=tuple(dict.fromkeys(legacy)),
    )


def describe_roles() -> list[dict[str, object]]:
    """Describe every role's setting names and permission needs (no values)."""
    return [
        {
            "role": spec.role.value,
            "purpose": spec.purpose,
            "writes": spec.writes,
            "key_prefix": spec.key_prefix,
            "required": list(spec.required_names()),
            "endpoint_alternative": ACCOUNT_ID,
            "credential_order": [list(pair.names) for pair in spec.credentials],
            "legacy_locations": [
                name for name in (spec.legacy_bucket, spec.legacy_endpoint) if name
            ],
            "cloudflare_token": (
                "Object Read & Write, scoped to the bucket"
                if spec.writes
                else "Object Read only, scoped to the bucket"
            ),
        }
        for spec in ROLES.values()
    ]
