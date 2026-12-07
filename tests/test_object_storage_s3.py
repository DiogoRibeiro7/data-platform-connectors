"""Tests for the S3-compatible object-store adapter."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace
from typing import Any

import pytest
from dataexcept import DependencyError, StorageError

from data_platform_connectors.object_storage.local import BlobStore
from data_platform_connectors.object_storage.s3 import S3BlobStore


class FakeS3Error(Exception):
    """Minimal botocore-style exception for adapter tests."""

    def __init__(self, code: str, status: int) -> None:
        super().__init__(code)
        self.response = {
            "Error": {"Code": code},
            "ResponseMetadata": {"HTTPStatusCode": status},
        }


class FakeS3Client:
    """In-memory S3 client implementing the calls used by S3BlobStore."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}
        self.list_calls: list[dict[str, object]] = []

    def put_object(self, **kwargs: object) -> dict[str, object]:
        bucket = str(kwargs["Bucket"])
        key = str(kwargs["Key"])
        body = kwargs["Body"]
        assert isinstance(body, bytes)
        self.objects[(bucket, key)] = body
        return {}

    def get_object(self, **kwargs: object) -> dict[str, object]:
        object_key = (str(kwargs["Bucket"]), str(kwargs["Key"]))
        if object_key not in self.objects:
            raise FakeS3Error("NoSuchKey", 404)
        return {
            "Body": BytesIO(self.objects[object_key]),
            "ContentLength": len(self.objects[object_key]),
        }

    def head_object(self, **kwargs: object) -> dict[str, object]:
        object_key = (str(kwargs["Bucket"]), str(kwargs["Key"]))
        if object_key not in self.objects:
            raise FakeS3Error("NotFound", 404)
        return {"ContentLength": len(self.objects[object_key])}

    def list_objects_v2(self, **kwargs: object) -> dict[str, Any]:
        self.list_calls.append(dict(kwargs))
        bucket = str(kwargs["Bucket"])
        prefix = str(kwargs["Prefix"])
        keys = sorted(
            key
            for (stored_bucket, key) in self.objects
            if stored_bucket == bucket and key.startswith(prefix)
        )
        start = 1 if kwargs.get("ContinuationToken") == "page-2" else 0
        page = keys[start : start + 1]
        truncated = start + 1 < len(keys)
        return {
            "Contents": [{"Key": key, "Size": len(self.objects[(bucket, key)])} for key in page],
            "IsTruncated": truncated,
            "NextContinuationToken": "page-2" if truncated else None,
        }


def test_s3_store_implements_blob_contract_and_namespace() -> None:
    client = FakeS3Client()
    store = S3BlobStore(client, bucket="platform", key_prefix="lab")
    first = store.put_bytes("bronze/events/b.jsonl", b"bb")
    store.put_bytes("bronze/events/a.jsonl", b"a")
    assert isinstance(store, BlobStore)
    assert client.objects[("platform", "lab/bronze/events/b.jsonl")] == b"bb"
    assert store.get_bytes("bronze/events/a.jsonl") == b"a"
    assert store.exists(first.key)
    assert not store.exists("bronze/events/missing.jsonl")
    assert [item.key for item in store.list_objects("bronze/events")] == [
        "bronze/events/a.jsonl",
        "bronze/events/b.jsonl",
    ]
    assert len(client.list_calls) == 2


def test_s3_exists_classifies_non_missing_backend_errors() -> None:
    class DeniedClient(FakeS3Client):
        def head_object(self, **kwargs: object) -> dict[str, object]:
            raise FakeS3Error("AccessDenied", 403)

    with pytest.raises(StorageError, match="AccessDenied") as error:
        S3BlobStore(DeniedClient(), bucket="platform").exists("private/object")

    assert isinstance(error.value.__cause__, FakeS3Error)
    assert error.value.operation == "stat"
    assert error.value.location == "s3://platform/private/object"


def test_s3_get_classifies_backend_read_errors() -> None:
    with pytest.raises(StorageError, match="NoSuchKey") as error:
        S3BlobStore(FakeS3Client(), bucket="platform").get_bytes("missing")

    assert isinstance(error.value.__cause__, FakeS3Error)
    assert error.value.operation == "read"


def test_s3_key_validation_is_not_wrapped() -> None:
    store = S3BlobStore(FakeS3Client(), bucket="platform")

    with pytest.raises(ValueError):
        store.get_bytes("")
    with pytest.raises(TypeError):
        store.exists(123)  # type: ignore[arg-type]


@pytest.mark.parametrize("body", [None, b"data", object()])
def test_s3_stream_rejects_missing_or_unmanaged_bodies(body: object) -> None:
    client = FakeS3Client()
    client.get_object = lambda **kwargs: {"ContentLength": 4, "Body": body}  # type: ignore[method-assign]
    with (
        pytest.raises(StorageError, match="S3 stream failed"),
        S3BlobStore(client, "platform").open_reader("raw/data"),
    ):
        pytest.fail("invalid stream must not be exposed")


def test_s3_stream_closes_when_caller_stops_reading_early() -> None:
    client = FakeS3Client()
    stream = BytesIO(b"data")
    client.get_object = lambda **kwargs: {"ContentLength": 4, "Body": stream}  # type: ignore[method-assign]
    with S3BlobStore(client, "platform").open_reader("raw/data") as (size, body):
        assert size == 4 and body.read(1) == b"d"
    assert stream.closed


@pytest.mark.parametrize("response", [None, []])
def test_s3_stream_rejects_non_mapping_responses(response: Any) -> None:
    client = FakeS3Client()
    client.get_object = lambda **kwargs: response  # type: ignore[method-assign]
    with (
        pytest.raises(StorageError, match="Invalid S3 response"),
        S3BlobStore(client, "platform").open_reader("raw/data"),
    ):
        pytest.fail("invalid response must not be exposed")


def test_s3_broken_config_factory_is_dependency_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken_config(**_kwargs: object) -> object:
        raise TypeError("incompatible Config")

    def fake_import(name: str) -> object:
        if name == "boto3":
            return SimpleNamespace(client=lambda *_args, **_kwargs: object())
        if name == "botocore.config":
            return SimpleNamespace(Config=broken_config)
        raise AssertionError(name)

    monkeypatch.setattr("data_platform_connectors.object_storage.s3.import_module", fake_import)

    with pytest.raises(DependencyError, match="Config construction failed") as error:
        S3BlobStore.from_boto3(bucket="platform")

    assert isinstance(error.value.__cause__, TypeError)
