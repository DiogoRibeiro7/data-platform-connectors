"""Explicit, credential-free S3 selection: validation, command-line arguments and opening."""

from __future__ import annotations

import argparse
import re
from typing import Any
from unittest.mock import patch

import pytest

from data_platform_connectors.object_storage.selection import (
    S3Storage,
    StorageConfigurationError,
    add_s3_arguments,
    s3_from_arguments,
)

SECRET = "https://private-user:password@private-host/secret"
INVALID_LOCATION = "Invalid S3 bucket, endpoint, region or key prefix."


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--object-root")
    add_s3_arguments(parser)
    return parser


def _parse(*arguments: str) -> S3Storage | None:
    return s3_from_arguments(_parser().parse_args(list(arguments)))


@pytest.mark.parametrize(
    "change",
    [
        {"bucket": ""},
        {"bucket": None},
        {"bucket": SECRET},
        {"bucket": "x"},
        {"region": "bad region"},
        {"region": 1},
        {"key_prefix": "../escape"},
        {"key_prefix": "/absolute"},
        {"key_prefix": "space "},
        {"key_prefix": "a//b"},
        {"key_prefix": "x\nsecret"},
        {"key_prefix": None},
        {"endpoint_url": SECRET},
        {"endpoint_url": "https://example.org/?token=secret"},
        {"endpoint_url": "https://example.org/#secret"},
        {"endpoint_url": "ftp://example.org"},
        {"endpoint_url": "https://example.org/path"},
        {"endpoint_url": "https://example.org:99999"},
        {"endpoint_url": "https://example.org\n"},
    ],
)
def test_invalid_location_configuration_is_rejected_without_echoing_values(change: Any) -> None:
    with pytest.raises(StorageConfigurationError) as error:
        S3Storage(**({"bucket": "platform"} | change))
    assert SECRET not in str(error.value) and "secret" not in str(error.value)
    assert str(error.value) == INVALID_LOCATION
    assert error.value.__cause__ is None and error.value.__suppress_context__


@pytest.mark.parametrize(
    "arguments",
    [
        {"bucket": "platform"},
        {"bucket": "example.bucket-1", "region": "auto"},
        {"bucket": "platform", "endpoint_url": "http://127.0.0.1:9000", "key_prefix": "ons/raw"},
        {"bucket": "platform", "endpoint_url": "https://objects.example.com/"},
        {"bucket": "platform", "endpoint_url": "https://objects.example.com:8443"},
    ],
)
def test_valid_locations_are_accepted(arguments: dict[str, str]) -> None:
    storage = S3Storage(**arguments)
    assert storage.to_dict()["bucket"] == arguments["bucket"]


def test_local_backend_is_the_default_and_rejects_s3_settings() -> None:
    assert _parse() is None
    assert _parse("--backend", "local") is None
    for flag, value in (
        ("--bucket", "platform"),
        ("--endpoint-url", "http://127.0.0.1:9000"),
        ("--region", "auto"),
        ("--key-prefix", "ons"),
    ):
        with pytest.raises(
            StorageConfigurationError, match=r"^S3 settings require --backend s3\.$"
        ):
            _parse(flag, value)


def test_s3_backend_builds_a_location_without_opening_it() -> None:
    with patch.object(S3Storage, "open", side_effect=AssertionError("S3 opened")):
        storage = _parse(
            "--backend",
            "s3",
            "--bucket",
            "platform",
            "--endpoint-url",
            "http://127.0.0.1:9000",
            "--region",
            "auto",
            "--key-prefix",
            "ons/raw",
        )
    assert storage == S3Storage("platform", "http://127.0.0.1:9000", "auto", "ons/raw")
    assert _parse("--backend", "s3", "--bucket", "platform") == S3Storage("platform")


def test_s3_backend_refuses_an_object_root_and_a_missing_bucket() -> None:
    with pytest.raises(
        StorageConfigurationError, match=r"^--object-root cannot accompany --backend s3\.$"
    ):
        _parse("--backend", "s3", "--bucket", "platform", "--object-root", "objects")
    with pytest.raises(StorageConfigurationError, match=re.escape(INVALID_LOCATION)):
        _parse("--backend", "s3")


def test_open_passes_the_location_and_no_credentials() -> None:
    storage = S3Storage("platform", "http://127.0.0.1:9000", "auto", "ons/raw")
    with patch("data_platform_connectors.object_storage.s3.S3BlobStore.from_boto3") as constructor:
        storage.open()
    constructor.assert_called_once_with(
        bucket="platform",
        endpoint_url="http://127.0.0.1:9000",
        region_name="auto",
        key_prefix="ons/raw",
    )
