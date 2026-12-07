"""Cloud Storage implementation of the platform ``BlobStore`` boundary (inactive provider).

The ``gcs`` provider is registered as inactive: creating a bucket requires billing, which
stays disabled, so ``GCS_BUCKET`` is empty and :func:`open_store` refuses. The adapter
exists so activation is a configuration change rather than new code; until then it is
exercised only against fakes and never contacts Google.

It mirrors :class:`~data_platform_connectors.object_storage.s3.S3BlobStore`: keys are
validated with :func:`~data_platform_connectors.object_storage.local.normalize_key`, an
optional key prefix namespaces every object, ``put_bytes`` replaces an existing object,
and listings are sorted by key.
Failures raise :class:`~dataexcept.StorageError` with a fixed description, never the
library's message. The client comes from ``google-cloud-storage`` (``poetry install
--extras gcs``), imported on first use, with ADC credentials.
"""

from __future__ import annotations

from collections.abc import Callable
from importlib import import_module
from typing import Any

from dataexcept import StorageError

from data_platform_connectors.google.auth import AdcCredentials
from data_platform_connectors.google.errors import GcpError, GcpPolicyError, sanitise
from data_platform_connectors.google.settings import GcpProject, InactiveServices
from data_platform_connectors.object_storage.local import StoredObject, normalize_key

ClientFactory = Callable[[GcpProject, AdcCredentials], Any]
CONTENT_TYPE = "application/octet-stream"


def default_client(project: GcpProject, adc: AdcCredentials) -> Any:
    try:
        module: Any = import_module("google.cloud.storage")
    except ImportError:
        raise GcpError(
            "open storage", "google-cloud-storage is not installed (poetry install --extras gcs)"
        ) from None
    return module.Client(project=project.project_id, credentials=adc.credentials)


def _not_found(error: Exception) -> bool:
    return type(error).__name__ == "NotFound" or getattr(error, "code", None) == 404


class GcsBlobStore:
    """A :class:`~data_platform_core.storage.store.BlobStore` over one Cloud Storage bucket."""

    def __init__(self, client: Any, bucket: str, key_prefix: str = "") -> None:
        if not isinstance(bucket, str) or not bucket.strip():
            raise ValueError("bucket must be a non-empty string")
        prefix = key_prefix.strip().replace("\\", "/").rstrip("/")
        self._client = client
        self._bucket_name = bucket.strip()
        self._bucket = client.bucket(self._bucket_name)
        self._key_prefix = normalize_key(prefix) if prefix else ""

    @property
    def bucket(self) -> str:
        return self._bucket_name

    @property
    def key_prefix(self) -> str:
        return self._key_prefix

    def _remote_key(self, key: str) -> str:
        normalized = normalize_key(key)
        return f"{self._key_prefix}/{normalized}" if self._key_prefix else normalized

    def _location(self, key: str = "") -> str:
        remote = self._remote_key(key) if key else self._key_prefix
        return f"gs://{self._bucket_name}/{remote}" if remote else f"gs://{self._bucket_name}"

    def _failure(self, key: str, operation: str, error: Exception) -> StorageError:
        category = sanitise(f"storage {operation}", error).category
        return StorageError(self._location(key), operation, f"Cloud Storage: {category}")

    def put_bytes(self, key: str, payload: bytes) -> StoredObject:
        if not isinstance(payload, bytes):
            raise TypeError("payload must be bytes")
        normalized = normalize_key(key)
        try:
            blob = self._bucket.blob(self._remote_key(normalized))
            blob.upload_from_string(payload, content_type=CONTENT_TYPE)
        except Exception as error:
            raise self._failure(normalized, "write", error) from None
        return StoredObject(key=normalized, size_bytes=len(payload))

    def get_bytes(self, key: str) -> bytes:
        normalized = normalize_key(key)
        try:
            payload = self._bucket.blob(self._remote_key(normalized)).download_as_bytes()
        except Exception as error:
            if _not_found(error):
                raise FileNotFoundError("Cloud Storage object is missing.") from None
            raise self._failure(normalized, "read", error) from None
        if not isinstance(payload, bytes):
            raise StorageError(self._location(normalized), "read", "Invalid Cloud Storage body.")
        return payload

    def exists(self, key: str) -> bool:
        normalized = normalize_key(key)
        try:
            found = self._bucket.blob(self._remote_key(normalized)).exists()
        except Exception as error:
            raise self._failure(normalized, "stat", error) from None
        return bool(found)

    def _logical_key(self, remote_key: str) -> str | None:
        if not self._key_prefix:
            return remote_key
        namespace = f"{self._key_prefix}/"
        if not remote_key.startswith(namespace):
            return None
        return remote_key[len(namespace) :] or None

    def list_objects(self, prefix: str = "") -> list[StoredObject]:
        if not isinstance(prefix, str):
            raise TypeError("prefix must be a string")
        logical = normalize_key(prefix) if prefix.strip() else ""
        remote_prefix = f"{self._key_prefix}/{logical}" if self._key_prefix else logical
        objects: list[StoredObject] = []
        try:
            # The iterator follows page tokens itself.
            for blob in self._client.list_blobs(self._bucket_name, prefix=remote_prefix):
                name, size = getattr(blob, "name", None), getattr(blob, "size", None)
                if not isinstance(name, str) or not isinstance(size, int) or name.endswith("/"):
                    continue  # Folder placeholders are not objects.
                key = self._logical_key(name)
                if key is not None:
                    objects.append(StoredObject(key=key, size_bytes=size))
        except Exception as error:
            raise self._failure(logical, "list", error) from None
        return sorted(objects, key=lambda item: item.key)


def open_store(
    project: GcpProject,
    inactive: InactiveServices,
    adc: AdcCredentials,
    *,
    key_prefix: str = "",
    client_factory: ClientFactory = default_client,
) -> GcsBlobStore:
    """Open the configured bucket; refuses while the provider is inactive (no bucket)."""
    if not inactive.gcs_bucket:
        raise GcpPolicyError(
            "Cloud Storage is inactive: GCS_BUCKET is empty. A bucket requires billing, "
            "which is an owner decision (docs/google-cloud.md)."
        )
    return GcsBlobStore(client_factory(project, adc), inactive.gcs_bucket, key_prefix)
