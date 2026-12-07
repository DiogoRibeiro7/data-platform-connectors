"""S3 client construction: the arguments the adapter passes, and a real client with the extra.

Nothing here opens a connection: building a boto3 client does not contact the endpoint.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import pytest

from data_platform_connectors.object_storage.s3 import MAX_ATTEMPTS, S3BlobStore

ENDPOINT = "http://127.0.0.1:9"


class Recorder:
    """Stand-in for ``boto3`` and ``botocore.config`` that records the factory arguments."""

    def __init__(self) -> None:
        self.config: dict[str, Any] = {}
        self.client: tuple[tuple[Any, ...], dict[str, Any]] = ((), {})

    def import_module(self, name: str) -> object:
        if name == "boto3":
            return SimpleNamespace(client=self._client)
        if name == "botocore.config":
            return SimpleNamespace(Config=self._config)
        raise AssertionError(name)

    def _config(self, **kwargs: Any) -> object:
        self.config = kwargs
        return "config"

    def _client(self, *args: Any, **kwargs: Any) -> object:
        self.client = (args, kwargs)
        return object()


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch) -> Recorder:
    recorder = Recorder()
    monkeypatch.setattr(
        "data_platform_connectors.object_storage.s3.import_module", recorder.import_module
    )
    return recorder


def test_custom_endpoint_uses_path_style_and_bounded_retries(recorder: Recorder) -> None:
    store = S3BlobStore.from_boto3(
        bucket="example-bucket",
        endpoint_url=ENDPOINT,
        region_name="auto",
        access_key_id="example-key",
        secret_access_key="example-secret",
        key_prefix="lab/",
    )
    assert recorder.config == {
        "signature_version": "s3v4",
        "retries": {"max_attempts": MAX_ATTEMPTS, "mode": "standard"},
        "s3": {"addressing_style": "path"},
    }
    assert recorder.client == (
        ("s3",),
        {
            "config": "config",
            "endpoint_url": ENDPOINT,
            "region_name": "auto",
            "aws_access_key_id": "example-key",
            "aws_secret_access_key": "example-secret",
        },
    )
    assert (store.bucket, store.key_prefix) == ("example-bucket", "lab")


def test_default_endpoint_leaves_addressing_and_credentials_to_the_sdk(recorder: Recorder) -> None:
    S3BlobStore.from_boto3(bucket="example-bucket")
    assert "s3" not in recorder.config
    assert recorder.client == (("s3",), {"config": "config"})


@pytest.mark.parametrize(
    ("endpoint", "force", "path_style"),
    [(None, True, True), (ENDPOINT, False, False), (ENDPOINT, None, True), (None, None, False)],
)
def test_force_path_style_overrides_the_default(
    recorder: Recorder, endpoint: str | None, force: bool | None, path_style: bool
) -> None:
    S3BlobStore.from_boto3(bucket="example-bucket", endpoint_url=endpoint, force_path_style=force)
    assert ("s3" in recorder.config) is path_style


def test_half_a_key_pair_is_refused_before_any_import(recorder: Recorder) -> None:
    with pytest.raises(ValueError, match="must be provided together"):
        S3BlobStore.from_boto3(bucket="example-bucket", access_key_id="example-key")
    assert recorder.client == ((), {})


def test_real_client_with_the_s3_extra() -> None:
    pytest.importorskip("boto3")
    store = S3BlobStore.from_boto3(
        bucket="example-bucket",
        endpoint_url=ENDPOINT,
        region_name="auto",
        access_key_id="example-key",
        secret_access_key="example-secret",
    )
    client = cast(Any, store._client)
    assert client.meta.endpoint_url == ENDPOINT
    assert client.meta.region_name == "auto"
    assert client.meta.config.signature_version == "s3v4"
    assert client.meta.config.s3 == {"addressing_style": "path"}
    # botocore counts ``max_attempts`` as retries after the first attempt, so a request is
    # tried at most MAX_ATTEMPTS + 1 times in total (unchanged from the lab).
    assert client.meta.config.retries == {
        "mode": "standard",
        "total_max_attempts": MAX_ATTEMPTS + 1,
    }
