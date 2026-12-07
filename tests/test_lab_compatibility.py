"""Byte-equality with data-platform-lab at the source commit.

Object keys, on-disk paths and temporary names, the S3 selection embedded in hashed job files,
the role and provider-settings descriptions and errors the lab prints as JSON, the connection
options built from those settings, and the synthetic vectors and distances its probes compare
must not change when the lab starts importing these modules from here: data and reports already
written depend on them. Nor may the statements, parameters and JSON column payloads the
run-metadata store sends to PostgreSQL, its advisory-lock key, or the calls the Kafka broker
makes on its client: recorded runs, running claims and published messages depend on them. Nor
may the provider report, capability listings, lookups and quota assessments the lab prints from
its provider registry once it registers its providers here, nor the public vendor facts of its
registry, which the documented profiles reproduce. Every expected value below was computed by
running the lab's own code at ``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src`` with
DataExcept 1.2.0) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and frozen here. All inputs
are neutral examples.
"""

from __future__ import annotations

import base64
import hashlib
import importlib
import json
import pathlib
import ssl
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from urllib.parse import quote_plus

import pytest
from data_platform_core.config import providers as core_providers
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.extensions import ExtensionPoint

from data_platform_connectors import parquet, vector
from data_platform_connectors.analytical.motherduck import settings as motherduck
from data_platform_connectors.document.mongodb import settings as mongodb
from data_platform_connectors.google import settings as gcp
from data_platform_connectors.object_storage.local import (
    LocalBlobStore,
    StorageKeyError,
    normalize_key,
)
from data_platform_connectors.object_storage.roles import (
    StorageRole,
    describe_roles,
    resolve_object_store,
)
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_connectors.object_storage.selection import S3Storage
from data_platform_connectors.providers import documented
from data_platform_connectors.providers import registry as provider_registry
from data_platform_connectors.relational.mysql import client as mysql_client
from data_platform_connectors.relational.mysql import publication as mysql_publication
from data_platform_connectors.relational.mysql import types as mysql_column_types
from data_platform_connectors.relational.postgresql import neon, run_metadata
from data_platform_connectors.relational.tidb import settings as tidb
from data_platform_connectors.streaming import kafka as streaming_kafka

SOURCE_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"

# normalize_key: (input, frozen output) and (input, error type, frozen message).
NORMALIZED: list[tuple[str, str]] = [
    ("a", "a"),
    ("a/b/c.txt", "a/b/c.txt"),
    ("  padded/key.txt  ", "padded/key.txt"),
    ("\tbronze/x\n", "bronze/x"),
    ("silver\\orders\\part-000.csv", "silver/orders/part-000.csv"),
    ("mixed/sep\\file.bin", "mixed/sep/file.bin"),
    ("a//b", "a/b"),
    ("a/./b", "a/b"),
    ("./a", "a"),
    ("a/.", "a"),
    ("a/", "a"),
    ("a/b/", "a/b"),
    ("./", "."),
    ("././", "."),
    ("...", "..."),
    ("a/.../b", "a/.../b"),
    (".hidden/.file", ".hidden/.file"),
    ("~/home", "~/home"),
    ("C:\\drive\\path", "C:/drive/path"),
    ("C:/drive", "C:/drive"),
    ("unicode/ünïcödé/ключ.txt", "unicode/ünïcödé/ключ.txt"),
    ("space in/name.txt", "space in/name.txt"),
    ("a\tb", "a\tb"),
]

REJECTED: list[tuple[object, type[Exception], str]] = [
    ("", StorageKeyError, "key must not be empty"),
    ("   ", StorageKeyError, "key must not be empty"),
    (".", StorageKeyError, "key must not be empty"),
    ("/", StorageKeyError, "key must not be empty"),
    ("..", StorageKeyError, "key must not contain traversal components"),
    ("../outside.txt", StorageKeyError, "key must not contain traversal components"),
    ("a/../b", StorageKeyError, "key must not contain traversal components"),
    ("a/..", StorageKeyError, "key must not contain traversal components"),
    ("/abs/key", StorageKeyError, "key must be relative"),
    ("//double/slash", StorageKeyError, "key must be relative"),
    ("\\\\server\\share", StorageKeyError, "key must be relative"),
    ("\\leading", StorageKeyError, "key must be relative"),
    (" /x", StorageKeyError, "key must be relative"),
    (1, TypeError, "key must be a string"),
    (None, TypeError, "key must be a string"),
    (b"bytes", TypeError, "key must be a string"),
]


@pytest.mark.parametrize(("key", "expected"), NORMALIZED)
def test_normalize_key_output_is_frozen(key: str, expected: str) -> None:
    assert normalize_key(key) == expected


@pytest.mark.parametrize(("key", "error", "message"), REJECTED)
def test_normalize_key_rejections_are_frozen(
    key: object, error: type[Exception], message: str
) -> None:
    with pytest.raises(error) as raised:
        normalize_key(cast(str, key))
    assert type(raised.value) is error
    assert str(raised.value) == message


# S3BlobStore: (key_prefix given, frozen key_prefix, frozen _location()).
S3_PREFIXES: list[tuple[str, str, str]] = [
    ("", "", "s3://example-bucket"),
    ("lab", "lab", "s3://example-bucket/lab"),
    ("lab/", "lab", "s3://example-bucket/lab"),
    (" lab/raw/ ", "lab/raw", "s3://example-bucket/lab/raw"),
    ("ns\\sub", "ns/sub", "s3://example-bucket/ns/sub"),
    ("research/curated", "research/curated", "s3://example-bucket/research/curated"),
    ("/", "", "s3://example-bucket"),
    ("a//", "a", "s3://example-bucket/a"),
]

# S3BlobStore._remote_key and _location: (key_prefix given, key, remote key, location).
S3_REMOTE_KEYS: list[tuple[str, str, str, str]] = [
    ("", "x", "x", "s3://example-bucket/x"),
    ("", "a/b.txt", "a/b.txt", "s3://example-bucket/a/b.txt"),
    ("", "a\\b.txt", "a/b.txt", "s3://example-bucket/a/b.txt"),
    ("", " k ", "k", "s3://example-bucket/k"),
    ("", "./x", "x", "s3://example-bucket/x"),
    ("lab", "x", "lab/x", "s3://example-bucket/lab/x"),
    ("lab", "a/b.txt", "lab/a/b.txt", "s3://example-bucket/lab/a/b.txt"),
    ("lab", "a\\b.txt", "lab/a/b.txt", "s3://example-bucket/lab/a/b.txt"),
    ("lab", " k ", "lab/k", "s3://example-bucket/lab/k"),
    ("lab", "./x", "lab/x", "s3://example-bucket/lab/x"),
    ("lab/", "x", "lab/x", "s3://example-bucket/lab/x"),
    ("lab/", "a/b.txt", "lab/a/b.txt", "s3://example-bucket/lab/a/b.txt"),
    ("lab/", "a\\b.txt", "lab/a/b.txt", "s3://example-bucket/lab/a/b.txt"),
    ("lab/", " k ", "lab/k", "s3://example-bucket/lab/k"),
    ("lab/", "./x", "lab/x", "s3://example-bucket/lab/x"),
    (" lab/raw/ ", "x", "lab/raw/x", "s3://example-bucket/lab/raw/x"),
    (" lab/raw/ ", "a/b.txt", "lab/raw/a/b.txt", "s3://example-bucket/lab/raw/a/b.txt"),
    (" lab/raw/ ", "a\\b.txt", "lab/raw/a/b.txt", "s3://example-bucket/lab/raw/a/b.txt"),
    (" lab/raw/ ", " k ", "lab/raw/k", "s3://example-bucket/lab/raw/k"),
    (" lab/raw/ ", "./x", "lab/raw/x", "s3://example-bucket/lab/raw/x"),
    ("ns\\sub", "x", "ns/sub/x", "s3://example-bucket/ns/sub/x"),
    ("ns\\sub", "a/b.txt", "ns/sub/a/b.txt", "s3://example-bucket/ns/sub/a/b.txt"),
    ("ns\\sub", "a\\b.txt", "ns/sub/a/b.txt", "s3://example-bucket/ns/sub/a/b.txt"),
    ("ns\\sub", " k ", "ns/sub/k", "s3://example-bucket/ns/sub/k"),
    ("ns\\sub", "./x", "ns/sub/x", "s3://example-bucket/ns/sub/x"),
    ("research/curated", "x", "research/curated/x", "s3://example-bucket/research/curated/x"),
    (
        "research/curated",
        "a/b.txt",
        "research/curated/a/b.txt",
        "s3://example-bucket/research/curated/a/b.txt",
    ),
    (
        "research/curated",
        "a\\b.txt",
        "research/curated/a/b.txt",
        "s3://example-bucket/research/curated/a/b.txt",
    ),
    ("research/curated", " k ", "research/curated/k", "s3://example-bucket/research/curated/k"),
    ("research/curated", "./x", "research/curated/x", "s3://example-bucket/research/curated/x"),
    ("/", "x", "x", "s3://example-bucket/x"),
    ("/", "a/b.txt", "a/b.txt", "s3://example-bucket/a/b.txt"),
    ("/", "a\\b.txt", "a/b.txt", "s3://example-bucket/a/b.txt"),
    ("/", " k ", "k", "s3://example-bucket/k"),
    ("/", "./x", "x", "s3://example-bucket/x"),
    ("a//", "x", "a/x", "s3://example-bucket/a/x"),
    ("a//", "a/b.txt", "a/a/b.txt", "s3://example-bucket/a/a/b.txt"),
    ("a//", "a\\b.txt", "a/a/b.txt", "s3://example-bucket/a/a/b.txt"),
    ("a//", " k ", "a/k", "s3://example-bucket/a/k"),
    ("a//", "./x", "a/x", "s3://example-bucket/a/x"),
]

# Keys and prefixes the adapter rejects: (value, error type name, frozen message).
S3_REJECTED_KEYS: list[tuple[str, str, str]] = [
    ("a/../b", "StorageKeyError", "key must not contain traversal components")
]
S3_REJECTED_PREFIXES: list[tuple[str, str, str]] = [
    ("../x", "StorageKeyError", "key must not contain traversal components")
]


def _s3(key_prefix: str) -> S3BlobStore:
    return S3BlobStore(cast(Any, object()), "example-bucket", key_prefix)


@pytest.mark.parametrize(("given", "key_prefix", "location"), S3_PREFIXES)
def test_s3_key_prefix_is_frozen(given: str, key_prefix: str, location: str) -> None:
    store = _s3(given)
    assert store.key_prefix == key_prefix
    assert store._location() == location


@pytest.mark.parametrize(("given", "key", "remote", "location"), S3_REMOTE_KEYS)
def test_s3_remote_key_is_frozen(given: str, key: str, remote: str, location: str) -> None:
    store = _s3(given)
    assert store._remote_key(key) == remote
    assert store._location(key) == location


@pytest.mark.parametrize(("key", "error", "message"), S3_REJECTED_KEYS)
@pytest.mark.parametrize("given", [row[0] for row in S3_PREFIXES])
def test_s3_rejected_keys_are_frozen(given: str, key: str, error: str, message: str) -> None:
    with pytest.raises(StorageKeyError) as raised:
        _s3(given)._remote_key(key)
    assert (type(raised.value).__name__, str(raised.value)) == (error, message)


@pytest.mark.parametrize(("given", "error", "message"), S3_REJECTED_PREFIXES)
def test_s3_rejected_prefixes_are_frozen(given: str, error: str, message: str) -> None:
    with pytest.raises(StorageKeyError) as raised:
        _s3(given)
    assert (type(raised.value).__name__, str(raised.value)) == (error, message)


# LocalBlobStore: keys written in order; payload i is f'payload-{i}'.
LOCAL_PUTS: list[str] = [
    "bronze/events/part-001.jsonl",
    "bronze/events/part-002.jsonl",
    "silver\\orders\\part-000.csv",
    "  gold/report.json ",
    "top.txt",
    ".hidden",
    "a/b/c/d/e.bin",
    "unicode/ключ.txt",
    "gold/report.json",
]
# (key given, stored key, size) for each put.
LOCAL_STORED: list[list[Any]] = [
    ["bronze/events/part-001.jsonl", "bronze/events/part-001.jsonl", 9],
    ["bronze/events/part-002.jsonl", "bronze/events/part-002.jsonl", 9],
    ["silver\\orders\\part-000.csv", "silver/orders/part-000.csv", 9],
    ["  gold/report.json ", "gold/report.json", 9],
    ["top.txt", "top.txt", 9],
    [".hidden", ".hidden", 9],
    ["a/b/c/d/e.bin", "a/b/c/d/e.bin", 9],
    ["unicode/ключ.txt", "unicode/ключ.txt", 9],
    ["gold/report.json", "gold/report.json", 9],
]
# (temporary file, target) of each atomic rename, relative to the root.
LOCAL_RENAMES: list[list[str]] = [
    ["bronze/events/.part-001.jsonl.tmp", "bronze/events/part-001.jsonl"],
    ["bronze/events/.part-002.jsonl.tmp", "bronze/events/part-002.jsonl"],
    ["silver/orders/.part-000.csv.tmp", "silver/orders/part-000.csv"],
    ["gold/.report.json.tmp", "gold/report.json"],
    [".top.txt.tmp", "top.txt"],
    ["..hidden.tmp", ".hidden"],
    ["a/b/c/d/.e.bin.tmp", "a/b/c/d/e.bin"],
    ["unicode/.ключ.txt.tmp", "unicode/ключ.txt"],
    ["gold/.report.json.tmp", "gold/report.json"],
]
LOCAL_FILES: list[str] = [
    ".hidden",
    "a/b/c/d/e.bin",
    "bronze/events/part-001.jsonl",
    "bronze/events/part-002.jsonl",
    "gold/report.json",
    "silver/orders/part-000.csv",
    "top.txt",
    "unicode/ключ.txt",
]
LOCAL_DIRECTORIES: list[str] = [
    "a",
    "a/b",
    "a/b/c",
    "a/b/c/d",
    "bronze",
    "bronze/events",
    "gold",
    "silver",
    "silver/orders",
    "unicode",
]
# list_objects(prefix) -> [(key, size)].
LOCAL_LISTINGS: dict[str, list[list[Any]]] = {
    "": [
        [".hidden", 9],
        ["a/b/c/d/e.bin", 9],
        ["bronze/events/part-001.jsonl", 9],
        ["bronze/events/part-002.jsonl", 9],
        ["gold/report.json", 9],
        ["silver/orders/part-000.csv", 9],
        ["top.txt", 9],
        ["unicode/ключ.txt", 9],
    ],
    "bronze/events": [["bronze/events/part-001.jsonl", 9], ["bronze/events/part-002.jsonl", 9]],
    "bronze/ev": [["bronze/events/part-001.jsonl", 9], ["bronze/events/part-002.jsonl", 9]],
    "gold": [["gold/report.json", 9]],
    "silver\\orders": [["silver/orders/part-000.csv", 9]],
    "missing": [],
}


def test_local_layout_and_temporary_names_are_frozen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = LocalBlobStore(tmp_path / "objects")
    root = store.root
    renames: list[list[str]] = []
    original = pathlib.Path.replace

    def recording_replace(self: Path, target: Any) -> Path:
        renames.append(
            [self.relative_to(root).as_posix(), Path(target).relative_to(root).as_posix()]
        )
        return original(self, target)

    monkeypatch.setattr(pathlib.Path, "replace", recording_replace)
    stored = []
    for index, key in enumerate(LOCAL_PUTS):
        result = store.put_bytes(key, f"payload-{index}".encode())
        stored.append([key, result.key, result.size_bytes])
    monkeypatch.undo()

    assert stored == LOCAL_STORED
    assert renames == LOCAL_RENAMES
    assert sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file()) == (
        LOCAL_FILES
    )
    assert sorted(p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_dir()) == (
        LOCAL_DIRECTORIES
    )
    listings = {
        prefix: [[item.key, item.size_bytes] for item in store.list_objects(prefix)]
        for prefix in LOCAL_LISTINGS
    }
    assert listings == LOCAL_LISTINGS


# S3Storage(**arguments).to_dict(): (arguments, frozen key order, frozen job-file text).
# The job-file text is json.dumps(indent=2, sort_keys=True, ensure_ascii=False) + newline,
# the serialization the lab hashes.
S3_STORAGE: list[tuple[dict[str, str], list[str], str]] = [
    (
        {"bucket": "example-bucket"},
        ["backend", "bucket", "key_prefix"],
        ('{\n  "backend": "s3",\n  "bucket": "example-bucket",\n  "key_prefix": ""\n}\n'),
    ),
    (
        {"bucket": "example-bucket", "region": "auto"},
        ["backend", "bucket", "key_prefix", "region"],
        (
            "{\n"
            '  "backend": "s3",\n'
            '  "bucket": "example-bucket",\n'
            '  "key_prefix": "",\n'
            '  "region": "auto"\n'
            "}\n"
        ),
    ),
    (
        {"bucket": "example-bucket", "endpoint_url": "http://127.0.0.1:9000"},
        ["backend", "bucket", "key_prefix", "endpoint_url"],
        (
            "{\n"
            '  "backend": "s3",\n'
            '  "bucket": "example-bucket",\n'
            '  "endpoint_url": "http://127.0.0.1:9000",\n'
            '  "key_prefix": ""\n'
            "}\n"
        ),
    ),
    (
        {
            "bucket": "example.bucket",
            "endpoint_url": "https://objects.example.com",
            "region": "auto",
            "key_prefix": "research/curated",
        },
        ["backend", "bucket", "key_prefix", "endpoint_url", "region"],
        (
            "{\n"
            '  "backend": "s3",\n'
            '  "bucket": "example.bucket",\n'
            '  "endpoint_url": "https://objects.example.com",\n'
            '  "key_prefix": "research/curated",\n'
            '  "region": "auto"\n'
            "}\n"
        ),
    ),
    (
        {
            "bucket": "example-bucket",
            "endpoint_url": "https://objects.example.com:8443/",
            "region": "example-region-1",
            "key_prefix": "a/b",
        },
        ["backend", "bucket", "key_prefix", "endpoint_url", "region"],
        (
            "{\n"
            '  "backend": "s3",\n'
            '  "bucket": "example-bucket",\n'
            '  "endpoint_url": "https://objects.example.com:8443/",\n'
            '  "key_prefix": "a/b",\n'
            '  "region": "example-region-1"\n'
            "}\n"
        ),
    ),
    (
        {"bucket": "example-bucket", "key_prefix": "données/brut"},
        ["backend", "bucket", "key_prefix"],
        (
            "{\n"
            '  "backend": "s3",\n'
            '  "bucket": "example-bucket",\n'
            '  "key_prefix": "données/brut"\n'
            "}\n"
        ),
    ),
]


@pytest.mark.parametrize(("arguments", "keys", "text"), S3_STORAGE)
def test_s3_storage_to_dict_is_frozen(
    arguments: dict[str, str], keys: list[str], text: str
) -> None:
    document = S3Storage(**arguments).to_dict()
    assert list(document) == keys
    assert json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n" == text


ACCOUNT = "0123456789abcdef0123456789abcdef"
ENDPOINT = f"https://{ACCOUNT}.r2.cloudflarestorage.com"
CURATED_KEY, CURATED_SECRET = "1" * 32, "2" * 64
READER_KEY, READER_SECRET = "3" * 32, "4" * 64
MIRROR_KEY, MIRROR_SECRET = "5" * 32, "6" * 64
LEGACY_KEY, LEGACY_SECRET = "7" * 32, "8" * 64


def _curated(**extra: str) -> dict[str, str]:
    return {
        "DPL_CURATED_BUCKET": "example-curated",
        "DPL_CURATED_ENDPOINT": ENDPOINT,
        "DPL_CURATED_ACCESS_KEY_ID": CURATED_KEY,
        "DPL_CURATED_SECRET_ACCESS_KEY": CURATED_SECRET,
        **extra,
    }


ROLE_CASES: dict[str, tuple[StorageRole, dict[str, Any]]] = {
    "publish": (StorageRole.CURATED_PUBLISH, {"environ": _curated()}),
    "read-least-privilege": (
        StorageRole.CURATED_READ,
        {
            "environ": _curated(
                DPL_CURATED_READ_ACCESS_KEY_ID=READER_KEY,
                DPL_CURATED_READ_SECRET_ACCESS_KEY=READER_SECRET,
            )
        },
    ),
    "read-publisher-fallback": (StorageRole.CURATED_READ, {"environ": _curated()}),
    "mirror": (
        StorageRole.RAW_MIRROR_READ,
        {
            "environ": {
                "DPL_MIRROR_BUCKET": "example-mirror",
                "DPL_MIRROR_ENDPOINT": ENDPOINT,
                "DPL_MIRROR_ACCESS_KEY_ID": MIRROR_KEY,
                "DPL_MIRROR_SECRET_ACCESS_KEY": MIRROR_SECRET,
            }
        },
    ),
    "derived-endpoint": (
        StorageRole.CURATED_PUBLISH,
        {
            "environ": {
                key: value
                for key, value in _curated(R2_ACCOUNT_ID=ACCOUNT).items()
                if key != "DPL_CURATED_ENDPOINT"
            }
        },
    ),
    "explicit-arguments": (
        StorageRole.CURATED_PUBLISH,
        {
            "environ": _curated(),
            "bucket": "another-bucket",
            "endpoint": f"https://{ACCOUNT}.eu.r2.cloudflarestorage.com",
        },
    ),
    "legacy": (
        StorageRole.CURATED_PUBLISH,
        {
            "environ": {
                "DPL_S3_BUCKET": "example-legacy",
                "DPL_S3_ENDPOINT_URL": ENDPOINT,
                "AWS_ACCESS_KEY_ID": LEGACY_KEY,
                "AWS_SECRET_ACCESS_KEY": LEGACY_SECRET,
            }
        },
    ),
}

# ObjectStoreSettings.describe() for each case above, and for settings read from files.
DESCRIPTIONS: dict[str, dict[str, Any]] = {
    "publish": {
        "role": "curated-publish",
        "provider": "cloudflare-r2",
        "bucket": "example-curated",
        "key_prefix": "research/curated",
        "endpoint": "https://***.r2.cloudflarestorage.com",
        "writes": True,
        "credential_names": ["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"],
        "least_privilege": True,
        "legacy_settings": [],
        "sources": {
            "bucket": "DPL_CURATED_BUCKET (process environment)",
            "credentials": "DPL_CURATED_ACCESS_KEY_ID (process environment)",
            "endpoint": "DPL_CURATED_ENDPOINT (process environment)",
        },
    },
    "read-least-privilege": {
        "role": "curated-read",
        "provider": "cloudflare-r2",
        "bucket": "example-curated",
        "key_prefix": "research/curated",
        "endpoint": "https://***.r2.cloudflarestorage.com",
        "writes": False,
        "credential_names": [
            "DPL_CURATED_READ_ACCESS_KEY_ID",
            "DPL_CURATED_READ_SECRET_ACCESS_KEY",
        ],
        "least_privilege": True,
        "legacy_settings": [],
        "sources": {
            "bucket": "DPL_CURATED_BUCKET (process environment)",
            "credentials": "DPL_CURATED_READ_ACCESS_KEY_ID (process environment)",
            "endpoint": "DPL_CURATED_ENDPOINT (process environment)",
        },
    },
    "read-publisher-fallback": {
        "role": "curated-read",
        "provider": "cloudflare-r2",
        "bucket": "example-curated",
        "key_prefix": "research/curated",
        "endpoint": "https://***.r2.cloudflarestorage.com",
        "writes": False,
        "credential_names": ["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"],
        "least_privilege": False,
        "legacy_settings": [],
        "sources": {
            "bucket": "DPL_CURATED_BUCKET (process environment)",
            "credentials": "DPL_CURATED_ACCESS_KEY_ID (process environment)",
            "endpoint": "DPL_CURATED_ENDPOINT (process environment)",
        },
    },
    "mirror": {
        "role": "raw-mirror-read",
        "provider": "cloudflare-r2",
        "bucket": "example-mirror",
        "key_prefix": "",
        "endpoint": "https://***.r2.cloudflarestorage.com",
        "writes": False,
        "credential_names": ["DPL_MIRROR_ACCESS_KEY_ID", "DPL_MIRROR_SECRET_ACCESS_KEY"],
        "least_privilege": True,
        "legacy_settings": [],
        "sources": {
            "bucket": "DPL_MIRROR_BUCKET (process environment)",
            "credentials": "DPL_MIRROR_ACCESS_KEY_ID (process environment)",
            "endpoint": "DPL_MIRROR_ENDPOINT (process environment)",
        },
    },
    "derived-endpoint": {
        "role": "curated-publish",
        "provider": "cloudflare-r2",
        "bucket": "example-curated",
        "key_prefix": "research/curated",
        "endpoint": "https://***.r2.cloudflarestorage.com",
        "writes": True,
        "credential_names": ["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"],
        "least_privilege": True,
        "legacy_settings": [],
        "sources": {
            "bucket": "DPL_CURATED_BUCKET (process environment)",
            "credentials": "DPL_CURATED_ACCESS_KEY_ID (process environment)",
            "endpoint": "derived from R2_ACCOUNT_ID (process environment)",
        },
    },
    "explicit-arguments": {
        "role": "curated-publish",
        "provider": "cloudflare-r2",
        "bucket": "another-bucket",
        "key_prefix": "research/curated",
        "endpoint": "https://***.eu.r2.cloudflarestorage.com",
        "writes": True,
        "credential_names": ["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"],
        "least_privilege": True,
        "legacy_settings": [],
        "sources": {
            "bucket": "command-line argument",
            "credentials": "DPL_CURATED_ACCESS_KEY_ID (process environment)",
            "endpoint": "command-line argument",
        },
    },
    "legacy": {
        "role": "curated-publish",
        "provider": "cloudflare-r2",
        "bucket": "example-legacy",
        "key_prefix": "research/curated",
        "endpoint": "https://***.r2.cloudflarestorage.com",
        "writes": True,
        "credential_names": ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"],
        "least_privilege": False,
        "legacy_settings": [
            "DPL_S3_BUCKET",
            "DPL_S3_ENDPOINT_URL",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
        ],
        "sources": {
            "bucket": "DPL_S3_BUCKET (process environment)",
            "credentials": "AWS_ACCESS_KEY_ID (process environment)",
            "endpoint": "DPL_S3_ENDPOINT_URL (process environment)",
        },
    },
    "files": {
        "role": "curated-publish",
        "provider": "cloudflare-r2",
        "bucket": "example-curated",
        "key_prefix": "research/curated",
        "endpoint": "https://***.r2.cloudflarestorage.com",
        "writes": True,
        "credential_names": ["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"],
        "least_privilege": True,
        "legacy_settings": [],
        "sources": {
            "bucket": "DPL_CURATED_BUCKET (.env.r2)",
            "credentials": "DPL_CURATED_ACCESS_KEY_ID (.env.local)",
            "endpoint": "derived from R2_ACCOUNT_ID (.env.r2)",
        },
    },
}

# describe_roles(): the value-free role catalogue.
CATALOGUE: list[dict[str, Any]] = [
    {
        "role": "raw-mirror-read",
        "purpose": "Read pinned raw objects from the registry's private R2 mirror.",
        "writes": False,
        "key_prefix": "",
        "required": [
            "DPL_MIRROR_BUCKET",
            "DPL_MIRROR_ENDPOINT",
            "DPL_MIRROR_ACCESS_KEY_ID",
            "DPL_MIRROR_SECRET_ACCESS_KEY",
        ],
        "endpoint_alternative": "R2_ACCOUNT_ID",
        "credential_order": [["DPL_MIRROR_ACCESS_KEY_ID", "DPL_MIRROR_SECRET_ACCESS_KEY"]],
        "legacy_locations": [],
        "cloudflare_token": "Object Read only, scoped to the bucket",
    },
    {
        "role": "curated-read",
        "purpose": "Resolve published Silver/Gold Parquet from the curated research archive.",
        "writes": False,
        "key_prefix": "research/curated",
        "required": [
            "DPL_CURATED_BUCKET",
            "DPL_CURATED_ENDPOINT",
            "DPL_CURATED_READ_ACCESS_KEY_ID",
            "DPL_CURATED_READ_SECRET_ACCESS_KEY",
        ],
        "endpoint_alternative": "R2_ACCOUNT_ID",
        "credential_order": [
            ["DPL_CURATED_READ_ACCESS_KEY_ID", "DPL_CURATED_READ_SECRET_ACCESS_KEY"],
            ["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"],
        ],
        "legacy_locations": ["DPL_S3_BUCKET", "DPL_S3_ENDPOINT_URL"],
        "cloudflare_token": "Object Read only, scoped to the bucket",
    },
    {
        "role": "curated-publish",
        "purpose": "Publish accepted Silver/Gold Parquet and catalogues to the curated archive.",
        "writes": True,
        "key_prefix": "research/curated",
        "required": [
            "DPL_CURATED_BUCKET",
            "DPL_CURATED_ENDPOINT",
            "DPL_CURATED_ACCESS_KEY_ID",
            "DPL_CURATED_SECRET_ACCESS_KEY",
        ],
        "endpoint_alternative": "R2_ACCOUNT_ID",
        "credential_order": [["DPL_CURATED_ACCESS_KEY_ID", "DPL_CURATED_SECRET_ACCESS_KEY"]],
        "legacy_locations": ["DPL_S3_BUCKET", "DPL_S3_ENDPOINT_URL"],
        "cloudflare_token": "Object Read & Write, scoped to the bucket",
    },
]


def _same(actual: object, expected: object) -> None:
    """Equal values and equal key order, as in the JSON the lab prints."""
    assert actual == expected
    assert json.dumps(actual) == json.dumps(expected)


@pytest.mark.parametrize("name", list(ROLE_CASES))
def test_resolved_role_descriptions_are_frozen(name: str) -> None:
    role, arguments = ROLE_CASES[name]
    _same(resolve_object_store(role, **arguments).describe(), DESCRIPTIONS[name])


def test_role_description_from_settings_files_is_frozen(tmp_path: Path) -> None:
    (tmp_path / ".env.example").write_text("", encoding="utf-8")
    (tmp_path / ".env.r2").write_text(
        f"DPL_CURATED_BUCKET=example-curated\nR2_ACCOUNT_ID={ACCOUNT}\n", encoding="utf-8"
    )
    (tmp_path / ".env.local").write_text(
        f"DPL_CURATED_ACCESS_KEY_ID={CURATED_KEY}\n"
        f"DPL_CURATED_SECRET_ACCESS_KEY={CURATED_SECRET}\n",
        encoding="utf-8",
    )
    resolved = resolve_object_store(StorageRole.CURATED_PUBLISH, environ={}, root=tmp_path)
    _same(resolved.describe(), DESCRIPTIONS["files"])


def test_role_catalogue_is_frozen() -> None:
    _same(describe_roles(), CATALOGUE)


def test_every_frozen_description_is_covered() -> None:
    assert set(DESCRIPTIONS) == {*ROLE_CASES, "files"}


# Provider settings and vector helpers ----------------------------------------------------
#
# ``_settings_reports`` and ``_vector_reports`` run every case below; at ``SOURCE_COMMIT`` the
# lab's code produced ``SETTINGS_REPORTS`` and ``VECTOR_REPORTS``. A settings case reports the
# value-free ``describe()`` and the connection options built from it, or the ``describe()`` of
# the ConfigurationError raised. Credentials are fake, and the two outputs that carry one (a
# MongoDB URI, the MotherDuck connection config) are frozen with it replaced by a placeholder.


def _report(render: Any, function: Any, *args: Any, **kwargs: Any) -> Any:
    try:
        resolved = function(*args, **kwargs)
    except ConfigurationError as error:
        return error.describe()
    return render(resolved)


def _with(base: dict[str, str], **overrides: str | None) -> dict[str, str]:
    """``base`` with ``overrides`` applied; ``None`` removes a name."""
    merged: dict[str, str | None] = {**base, **overrides}
    return {name: value for name, value in merged.items() if value is not None}


def _write(root: Path, files: dict[str, str]) -> None:
    for name, text in files.items():
        (root / name).write_text(text, encoding="utf-8")


TIDB_HOST = "gateway01.example-region-1.prod.aws.tidbcloud.com"
TIDB_PREFIX = "Ab12Cd34Ef56Gh7"
TIDB_BASE = {
    "TIDB_HOST": TIDB_HOST,
    "TIDB_PORT": "4000",
    "TIDB_DATABASE": "example_db",
    "TIDB_USER": f"{TIDB_PREFIX}.root",
    "TIDB_PASSWORD": "AdminSecretValue1",
    "TIDB_WRITER_USER": f"{TIDB_PREFIX}.dpl_writer",
    "TIDB_WRITER_PASSWORD": "WriterSecretValue2",
    "TIDB_READER_USER": f"{TIDB_PREFIX}.dpl_reader",
    "TIDB_READER_PASSWORD": "ReaderSecretValue3",
}
# (role, environment); TIDB_DATABASE is set, so no default database is involved.
TIDB_CASES: dict[str, tuple[str, dict[str, str]]] = {
    "cloud-writer": ("writer", TIDB_BASE),
    "cloud-alicloud-dev": (
        "reader",
        _with(
            TIDB_BASE,
            TIDB_HOST="Gateway02.Example-Region-2.dev.alicloud.tidbcloud.com",
            TIDB_PORT=None,
        ),
    ),
    "other-host": (
        "reader",
        _with(TIDB_BASE, TIDB_HOST="db.example.org", TIDB_PORT="3306", TIDB_READER_USER="reader"),
    ),
    "loopback-without-tls": (
        "reader",
        _with(
            TIDB_BASE,
            TIDB_HOST="127.0.0.1",
            TIDB_SSL_VERIFY_CERT="false",
            TIDB_SSL_VERIFY_IDENTITY="no",
            TIDB_READER_USER="reader",
        ),
    ),
    "loopback-with-tls": (
        "writer",
        _with(TIDB_BASE, TIDB_HOST="localhost", TIDB_SSL_VERIFY_CERT="YES", TIDB_WRITER_USER="w"),
    ),
    "writer-pair-missing": (
        "writer",
        _with(TIDB_BASE, TIDB_WRITER_USER=None, TIDB_WRITER_PASSWORD=None),
    ),
    "half-set-pair": ("reader", _with(TIDB_BASE, TIDB_READER_PASSWORD=None)),
    "administrator-as-writer": ("writer", _with(TIDB_BASE, TIDB_WRITER_USER=f"{TIDB_PREFIX}.root")),
    "remote-tls-off": (
        "reader",
        _with(TIDB_BASE, TIDB_SSL_VERIFY_CERT="false", TIDB_SSL_VERIFY_IDENTITY="0"),
    ),
    "cloud-user-without-prefix": ("reader", _with(TIDB_BASE, TIDB_READER_USER="dpl_reader")),
    "missing-ca-file": ("reader", _with(TIDB_BASE, TIDB_CA_PATH="does-not-exist.pem")),
    "many-problems": (
        "reader",
        _with(
            TIDB_BASE,
            TIDB_HOST="bad host",
            TIDB_PORT="70000",
            TIDB_DATABASE="Information_Schema",
            TIDB_SSL_VERIFY_CERT="maybe",
            TIDB_READER_USER=None,
        ),
    ),
}
# (role, environment) without TIDB_DATABASE: the lab's DEFAULT_DATABASE applies, so these are
# compared in lab mode, with DEFAULT_DATABASE set to the lab's value.
TIDB_DEFAULT_DATABASE_CASES: dict[str, tuple[str, dict[str, str]]] = {
    "default-database": ("reader", _with(TIDB_BASE, TIDB_DATABASE=None)),
    "default-database-and-port": ("admin", _with(TIDB_BASE, TIDB_DATABASE=None, TIDB_PORT=None)),
    "nothing-set": ("reader", {}),
}
TIDB_HOSTS = [
    TIDB_HOST,
    "gateway02.example-region-2.dev.alicloud.tidbcloud.com",
    "gateway1.example-region-1.prod.aws.tidbcloud.com",
    "gateway01.example-region-1.prod.gcp.tidbcloud.com",
    "GATEWAY01.EXAMPLE-REGION-1.PROD.AWS.TIDBCLOUD.COM",
    "db.example.org",
]
TIDB_USERS = [f"{TIDB_PREFIX}.dpl_writer", "root", "a.b.c", "x" * 21 + ".user", "prefix.", ".user"]


def _tidb_report(role: str, environ: dict[str, str]) -> Any:
    return _report(
        lambda settings: settings.describe(),
        tidb.resolve_tidb,
        tidb.TidbRole(role),
        environ=environ,
    )


def _tidb_files_report(root: Path) -> dict[str, object]:
    """Layered files, a CA file and a process override, read through ``DPL_ENV_DIR``."""
    _write(
        root,
        {
            ".env.example": "",
            ".env": "TIDB_PORT=4001\nTIDB_DATABASE=shared_db\n",
            ".env.tidb": (
                f"TIDB_HOST={TIDB_HOST}\nTIDB_PORT=4000\nTIDB_DATABASE=example_db\n"
                f"TIDB_READER_USER={TIDB_PREFIX}.dpl_reader\nTIDB_READER_PASSWORD=FileSecret4\n"
                f"TIDB_CA_PATH={root.as_posix()}/example-ca.pem\n"
            ),
            ".env.local": "TIDB_READER_PASSWORD=LocalSecret5\n",
            "example-ca.pem": "placeholder, never read\n",
        },
    )
    environ = {"DPL_ENV_DIR": str(root), "TIDB_DATABASE": "example_override"}
    settings = tidb.resolve_tidb(tidb.TidbRole.READER, environ=environ, root=root)
    return {
        "describe": settings.describe(),
        "password_from_local_file": settings.password.reveal() == "LocalSecret5",
    }


MONGO_HOST = "example-cluster.ab12cd.mongodb.net"
MONGO_USER = "dpl_user"
MONGO_PASSWORD = "p@ss:w/rd#Secret1"
MONGO_LITERAL = (
    f"mongodb+srv://{MONGO_USER}:{quote_plus(MONGO_PASSWORD)}@{MONGO_HOST}/example_db"
    "?retryWrites=true"
)
MONGO_BASE = {
    "MONGODB_CLUSTER": "example-cluster",
    "MONGODB_HOST": MONGO_HOST,
    "MONGODB_DATABASE": "example_db",
    "MONGODB_USERNAME": MONGO_USER,
    "MONGODB_PASSWORD": MONGO_PASSWORD,
    "MONGODB_URI": (
        "mongodb+srv://${MONGODB_USERNAME}:${MONGODB_PASSWORD}@${MONGODB_HOST}/"
        "${MONGODB_DATABASE}?retryWrites=true&w=majority&appName=${MONGODB_CLUSTER}"
    ),
}
# (environment, resolve_mongodb options).
MONGO_CASES: dict[str, tuple[dict[str, str], dict[str, bool]]] = {
    "canonical": (MONGO_BASE, {}),
    "canonical-tuned-without-cluster": (
        _with(
            MONGO_BASE,
            MONGODB_CLUSTER=None,
            MONGODB_CONNECT_TIMEOUT_MS="5000",
            MONGODB_SOCKET_TIMEOUT_MS="600000",
            MONGODB_MAX_POOL_SIZE="1",
        ),
        {},
    ),
    "canonical-with-agreeing-legacy": (
        _with(
            MONGO_BASE,
            ONS_PAY_MONGODB_URI=f"mongodb+srv://{MONGO_USER}:other@{MONGO_HOST}/",
            ONS_PAY_MONGODB_DATABASE="example_db",
        ),
        {},
    ),
    "literal-only": ({"MONGODB_URI": MONGO_LITERAL}, {"require_atlas": True}),
    "legacy-local": (
        {
            "ONS_PAY_MONGODB_URI": "mongodb://127.0.0.1:27017",
            "ONS_PAY_MONGODB_DATABASE": "local_test",
        },
        {},
    ),
    "compose-service": ({"MONGODB_URI": "mongodb://mongodb:27017/example_db?tls=true"}, {}),
    "nothing-set": ({}, {}),
    "unknown-template-reference": (
        _with(MONGO_BASE, MONGODB_URI="mongodb+srv://${OTHER_SECRET}@x/"),
        {},
    ),
    "literal-other-host": (
        _with(MONGO_BASE, MONGODB_URI=f"mongodb+srv://{MONGO_USER}:x@other.zz99yy.mongodb.net/"),
        {},
    ),
    "literal-other-database": (
        _with(MONGO_BASE, MONGODB_URI=f"mongodb+srv://{MONGO_USER}:x@{MONGO_HOST}/elsewhere"),
        {},
    ),
    "legacy-other-user": (
        _with(MONGO_BASE, ONS_PAY_MONGODB_URI=f"mongodb+srv://someone:p@{MONGO_HOST}/"),
        {},
    ),
    "legacy-other-database": (_with(MONGO_BASE, ONS_PAY_MONGODB_DATABASE="other_db"), {}),
    "legacy-refused": (
        {"ONS_PAY_MONGODB_URI": "mongodb://127.0.0.1:27017", "MONGODB_DATABASE": "example_db"},
        {"allow_legacy": False},
    ),
    "half-set-credentials": (_with(MONGO_BASE, MONGODB_PASSWORD=None), {}),
    "reserved-database": (_with(MONGO_BASE, MONGODB_DATABASE="Admin"), {}),
    "not-an-atlas-host": (_with(MONGO_BASE, MONGODB_HOST="db.example.com"), {}),
    "malformed-cluster-and-numbers": (
        _with(
            MONGO_BASE,
            MONGODB_CLUSTER="-bad",
            MONGODB_CONNECT_TIMEOUT_MS="5",
            MONGODB_MAX_POOL_SIZE="500",
        ),
        {},
    ),
    "atlas-without-tls": (
        {"MONGODB_URI": f"mongodb://{MONGO_USER}:x@{MONGO_HOST}:27017/", "MONGODB_DATABASE": "db"},
        {},
    ),
    "unknown-host": ({"MONGODB_URI": "mongodb://db.example.com:27017/example_db"}, {}),
    "local-refused-when-atlas-required": (
        {"ONS_PAY_MONGODB_URI": "mongodb://localhost:27017", "MONGODB_DATABASE": "example_db"},
        {"require_atlas": True},
    ),
    "malformed-uri": ({"MONGODB_URI": "mongodb+srv://u:p@[bad/", "MONGODB_DATABASE": "db"}, {}),
}
MONGO_ATLAS = {
    "MONGODB_CLUSTER": "example-cluster",
    "MONGODB_ATLAS_PROJECT_ID": "0123456789abcdef01234567",
    "MONGODB_ATLAS_CLIENT_ID": "mdb_sa_id_0123456789abcdef01234567",
    "MONGODB_ATLAS_CLIENT_SECRET": "mdb_sa_sk_SecretValue0123456789",
}
MONGO_ATLAS_CASES: dict[str, dict[str, str]] = {
    "complete": MONGO_ATLAS,
    "nothing-set": {"MONGODB_CLUSTER": "example-cluster"},
    "project-only": {"MONGODB_ATLAS_PROJECT_ID": "0123456789abcdef01234567"},
    "malformed": _with(
        MONGO_ATLAS,
        MONGODB_ATLAS_PROJECT_ID="not-a-project",
        MONGODB_ATLAS_CLIENT_SECRET="short",
        MONGODB_CLUSTER="-bad",
    ),
}


def _mongo_render(settings: Any) -> dict[str, object]:
    return {
        "describe": settings.describe(),
        "client_options": settings.client_options(),
        "uri": settings.uri.reveal().replace(quote_plus(MONGO_PASSWORD), "<password>"),
    }


def _mongo_files_report(root: Path) -> dict[str, object]:
    _write(
        root,
        {
            ".env.example": "",
            ".env.mongodb": "".join(f"{name}={value}\n" for name, value in MONGO_BASE.items()),
        },
    )
    environ = {"DPL_ENV_DIR": str(root), "MONGODB_DATABASE": "example_override"}
    return mongodb.resolve_mongodb(environ=environ, root=root).describe()


def _jwt(claims: object) -> str:
    def segment(value: object) -> str:
        raw = json.dumps(value).encode("utf-8")
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")

    return ".".join((segment({"alg": "none"}), segment(claims), "c2lnbmF0dXJl"))


MOTHERDUCK_TOKEN = "dpltestAAAA.dpltestBBBB.dpltestCCCC"  # shaped like a token; not a credential
MOTHERDUCK_BASE = {
    "MOTHERDUCK_TOKEN": MOTHERDUCK_TOKEN,
    "MOTHERDUCK_ORGANIZATION": "example_org",
    "MOTHERDUCK_DATABASE": "example_db",
    "MOTHERDUCK_SCHEMA": "main",
}
MOTHERDUCK_CASES: dict[str, dict[str, str]] = {
    "complete": MOTHERDUCK_BASE,
    "defaults-with-expiring-token": {
        "MOTHERDUCK_TOKEN": _jwt({"exp": 1_900_000_000, "sub": "x"}),
        "MOTHERDUCK_DATABASE": "example_db",
    },
    "literal-uri": _with(
        MOTHERDUCK_BASE, MOTHERDUCK_URI="md:example_db?saas_mode=true&attach_mode=single"
    ),
    "token-missing": _with(MOTHERDUCK_BASE, MOTHERDUCK_TOKEN=None),
    "token-malformed": _with(MOTHERDUCK_BASE, MOTHERDUCK_TOKEN="short.token.value"),
    "database-reserved": _with(MOTHERDUCK_BASE, MOTHERDUCK_DATABASE="My_DB"),
    "database-as-uri": _with(MOTHERDUCK_BASE, MOTHERDUCK_DATABASE="md:example_db"),
    "schema-reserved": _with(MOTHERDUCK_BASE, MOTHERDUCK_SCHEMA="PG_CATALOG"),
    "organization-malformed": _with(MOTHERDUCK_BASE, MOTHERDUCK_ORGANIZATION="org name"),
    "everything-missing": {},
}
# MOTHERDUCK_URI values: accepted (the target is unchanged) or refused.
MOTHERDUCK_URIS = [
    "md:${MOTHERDUCK_DATABASE}",
    "md:${MOTHERDUCK_DATABASE}?saas_mode=true",
    "md:example_db",
    "MD:example_db?dbinstance_inactivity_ttl=0s",
    "md:",
    f"md:example_db?motherduck_token={MOTHERDUCK_TOKEN}",
    "md:?TOKEN=x",
    "md:${MOTHERDUCK_TOKEN}",
    "md:${HOME}",
    "md:another_database",
    "md:example_db?unknown=1",
    "md:example_db?saas_mode",
    "duckdb:///example.duckdb",
]
# Token expiry, decoded locally from the JWT payload.
MOTHERDUCK_EXPIRY_TOKENS = {
    "expiring": _jwt({"exp": 1_900_000_000}),
    "without-expiry": _jwt({"sub": "no expiry"}),
    "text-expiry": _jwt({"exp": "soon"}),
    "boolean-expiry": _jwt({"exp": True}),
    "float-expiry": _jwt({"exp": 1.5}),
    "overflowing-expiry": _jwt({"exp": 10**20}),
    "list-claims": _jwt([1, 2, 3]),
    "not-a-jwt": MOTHERDUCK_TOKEN,
}
MOTHERDUCK_TARGETS: dict[str, dict[str, str]] = {
    "database-and-schema": {"MOTHERDUCK_DATABASE": "example_db", "MOTHERDUCK_SCHEMA": "Analytics"},
    "nothing-set": {"MOTHERDUCK_TOKEN": MOTHERDUCK_TOKEN},
    "reserved": {"MOTHERDUCK_DATABASE": "main", "MOTHERDUCK_SCHEMA": "information_schema"},
}


def _motherduck_render(settings: Any) -> dict[str, object]:
    config = settings.connection_config()
    return {
        "describe": settings.describe(),
        "uris": [
            settings.uri(saas_mode=True),
            settings.uri(saas_mode=False),
            settings.uri(saas_mode=True, with_database=False),
            settings.uri(saas_mode=False, with_database=False),
        ],
        "connection_config": {**config, "motherduck_token": "<token>"},
        "token_in_config": config["motherduck_token"] == settings.token.reveal(),
    }


def _motherduck_uri_report(uri: str) -> Any:
    return _report(
        lambda settings: settings.uri(saas_mode=True),
        motherduck.resolve_motherduck,
        environ=_with(MOTHERDUCK_BASE, MOTHERDUCK_URI=uri),
    )


def _motherduck_expiry(token: str) -> Any:
    environ = _with(MOTHERDUCK_BASE, MOTHERDUCK_TOKEN=token)
    return motherduck.resolve_motherduck(environ=environ).token_expiry().describe()


GCP_PROJECT = "example-project-1"
GCP_NUMBER = "123456789012"
GCP_SERVICE_ACCOUNT = f"example-ci@{GCP_PROJECT}.iam.gserviceaccount.com"
GCP_PROVIDER = (
    f"projects/{GCP_NUMBER}/locations/global/workloadIdentityPools/example-pool"
    "/providers/example-provider"
)
GCP_BASE = {
    "GOOGLE_CLOUD_PROJECT": GCP_PROJECT,
    "GOOGLE_CLOUD_PROJECT_NUMBER": GCP_NUMBER,
    "GCP_AUTH_MODE": "adc",
    "GCP_WORKLOAD_IDENTITY_PROVIDER": GCP_PROVIDER,
    "GCP_SERVICE_ACCOUNT": GCP_SERVICE_ACCOUNT,
    "BIGQUERY_DATASET": "example_dataset",
    "BIGQUERY_LOCATION": "US",
    "BIGQUERY_MODE": "sandbox",
    "BIGQUERY_MAX_BYTES_BILLED": "10485760",
    "FIRESTORE_DATABASE": "(default)",
    "FIRESTORE_LOCATION": "nam5",
    "GCP_ALLOW_BILLING": "false",
}
# (resolver, environment).
GCP_CASES: dict[str, tuple[str, dict[str, str]]] = {
    "project-explicit-policy": (
        "project",
        _with(GCP_BASE, GCP_AUTH_MODE=" Workload-Identity ", GCP_ALLOW_BILLING="TRUE"),
    ),
    "project-missing": ("project", {}),
    "project-malformed": (
        "project",
        _with(
            GCP_BASE,
            GOOGLE_CLOUD_PROJECT="Bad_Project",
            GOOGLE_CLOUD_PROJECT_NUMBER="12ab",
            GCP_AUTH_MODE="service-account-key",
            GCP_ALLOW_BILLING="maybe",
        ),
    ),
    "bigquery-defaults": (
        "bigquery",
        _with(GCP_BASE, BIGQUERY_MODE=None, BIGQUERY_MAX_BYTES_BILLED=None),
    ),
    "bigquery-standard": (
        "bigquery",
        _with(
            GCP_BASE,
            BIGQUERY_MODE="Standard",
            GCP_ALLOW_BILLING="true",
            BIGQUERY_LOCATION="europe-west2",
            BIGQUERY_MAX_BYTES_BILLED=str(1 << 40),
        ),
    ),
    "bigquery-standard-without-billing": ("bigquery", _with(GCP_BASE, BIGQUERY_MODE="standard")),
    "bigquery-malformed": (
        "bigquery",
        _with(
            GCP_BASE,
            BIGQUERY_DATASET="has-dash",
            BIGQUERY_LOCATION="Mars",
            BIGQUERY_MODE="premium",
            BIGQUERY_MAX_BYTES_BILLED=str((1 << 40) + 1),
        ),
    ),
    "bigquery-zero-bytes": ("bigquery", _with(GCP_BASE, BIGQUERY_MAX_BYTES_BILLED="0")),
    "firestore-blank-database": ("firestore", _with(GCP_BASE, FIRESTORE_DATABASE="")),
    "firestore-malformed": (
        "firestore",
        _with(GCP_BASE, FIRESTORE_DATABASE="Not Valid", FIRESTORE_LOCATION="Mars"),
    ),
    "firestore-location-missing": ("firestore", _with(GCP_BASE, FIRESTORE_LOCATION=None)),
    "federation": ("federation", GCP_BASE),
    "federation-other-project-number": (
        "federation",
        _with(
            GCP_BASE,
            GCP_WORKLOAD_IDENTITY_PROVIDER=GCP_PROVIDER.replace(GCP_NUMBER, "999999999999"),
        ),
    ),
    "federation-other-project": (
        "federation",
        _with(GCP_BASE, GCP_SERVICE_ACCOUNT="example-ci@other-project-1.iam.gserviceaccount.com"),
    ),
    "federation-malformed": (
        "federation",
        _with(GCP_BASE, GCP_WORKLOAD_IDENTITY_PROVIDER="github", GCP_SERVICE_ACCOUNT="x@a.example"),
    ),
    "federation-missing": (
        "federation",
        _with(GCP_BASE, GCP_SERVICE_ACCOUNT=None, GCP_WORKLOAD_IDENTITY_PROVIDER=None),
    ),
    "inactive": (
        "inactive",
        {
            "GCS_BUCKET": "example-bucket",
            "GCS_LOCATION": "us-east1",
            "BIGLAKE_CATALOG": "example_catalog",
            "PUBSUB_TOPIC": "example-topic",
        },
    ),
    "inactive-malformed": (
        "inactive",
        {"PUBSUB_TOPIC": "goog-reserved", "GCS_BUCKET": "Bad Bucket", "GCS_LOCATION": "Mars"},
    ),
}


def _gcp_render(settings: Any) -> dict[str, object]:
    report: dict[str, object] = {"describe": settings.describe()}
    if isinstance(settings, gcp.BigQuerySettings):
        report.update(dataset_ref=settings.dataset_ref, sandbox=settings.sandbox)
    if isinstance(settings, gcp.FederationSettings):
        report.update(pool=settings.pool, provider_id=settings.provider_id)
    return report


def _gcp_files_report(root: Path) -> dict[str, object]:
    _write(
        root,
        {
            ".env.example": "",
            ".env.gcp": (
                f"GOOGLE_CLOUD_PROJECT={GCP_PROJECT}\nGOOGLE_CLOUD_PROJECT_NUMBER={GCP_NUMBER}\n"
                "FIRESTORE_LOCATION=nam5\nGCP_ACCESS_TOKEN=\n"
                "GOOGLE_APPLICATION_CREDENTIALS=/tmp/key.json\nGCP_PRIVATE_KEY=-----BEGIN\n"
            ),
            ".env.local": "FIRESTORE_DATABASE=example-db\n",
        },
    )
    environ = {"DPL_ENV_DIR": str(root), "GCP_ALLOW_BILLING": "true"}
    return {
        "describe": gcp.resolve_firestore(environ=environ, root=root).describe(),
        "credential_like_names": gcp.credential_like_names(root),
        "credential_like_names_without_root": gcp.credential_like_names(None),
    }


NEON_FILES: dict[str, str | None] = {
    "both-urls": (
        "DATABASE_URL=postgresql://db.example.org/pooled\n"
        "DATABASE_URL_UNPOOLED='postgresql://db.example.org/direct'\n"
        "NEON_AUTH_BASE_URL=https://auth.example.org\n"
    ),
    "pooled-only": "DATABASE_URL=postgresql://db.example.org/pooled\nDATABASE_URL_UNPOOLED=\n",
    "no-urls": "PGHOST=db.example.org\n",
    "missing": None,
    "unterminated": 'DATABASE_URL="unterminated\n',
    "duplicate": "DATABASE_URL=a\nDATABASE_URL=b\n",
    "export-prefix": "export DATABASE_URL=x\n",
}


def _neon_report(root: Path, name: str) -> list[Any]:
    path = root / f".env.{name}"
    text = NEON_FILES[name]
    if text is not None:
        path.write_text(text, encoding="utf-8")
    try:
        urls = neon.neon_connection_urls(path)
    except neon.NeonEnvironmentError as error:
        return [str(error), error.__cause__ is None and error.__suppress_context__]
    return list(urls.items())


# synthetic_vectors(count, dimensions, seed): components are frozen as numerators over 1024.
VECTOR_SYNTHETIC: list[tuple[int, int, str | None]] = [
    (1, 1, None),
    (3, 4, None),
    (4, 8, "s"),
    (2, 3, ""),
    (2, 5, "ünïcödé"),
]
# Larger outputs, frozen as the SHA-256 of their repr.
VECTOR_DIGESTS: list[tuple[int, int, str | None]] = [
    (1000, 16, None),
    (64, 1536, "wide"),
    (5000, 1, "single"),
]
VECTOR_INVALID: list[tuple[str, list[Any]]] = [
    ("synthetic_vectors", [0, 1]),
    ("synthetic_vectors", [100_001, 1]),
    ("synthetic_vectors", [1, 0]),
    ("synthetic_vectors", [1, 16_384]),
    ("check_dimensions", [True]),
    ("check_dimensions", [2.0]),
    ("check_dimensions", [16_383]),
    ("validate", [[]]),
    ("validate", [[1, 2.5, -0.0]]),
    ("validate", [[float("nan")]]),
    ("validate", [[float("-inf")]]),
    ("validate", [[True]]),
    ("validate", [["1"]]),
    ("validate", [[0.0] * 16_384]),
    ("cosine_distance", [[0, 0], [1, 1]]),
    ("cosine_distance", [[1], [1, 2]]),
    ("l2_distance", [[1], [1, 2]]),
    ("nearest", [[1.0, 0.0], [[1.0, 0.0]], 0, "l2"]),
    ("nearest", [[1.0, 0.0], [[1.0, 0.0]], 2, "l2"]),
]
VECTOR_PAIRS: list[tuple[list[float], list[float]]] = [
    ([1, 0], [0, 1]),
    ([1, 1], [2, 2]),
    ([1, 2, 3], [-3, -2, -1]),
    ([0.5, -0.25, 1.0], [0.125, 0.75, -1.0]),
]


def _vector_rows(vectors: list[tuple[float, ...]]) -> list[list[int]]:
    assert all(type(value) is float for row in vectors for value in row)
    return [[int(value * 1024) for value in row] for row in vectors]


def _vector_outcome(name: str, args: list[Any]) -> list[Any]:
    try:
        return ["ok", getattr(vector, name)(*args)]
    except ValueError as error:
        return ["ValueError", str(error)]


def _vector_reports() -> dict[str, Any]:
    def synthetic(count: int, dimensions: int, seed: str | None) -> list[tuple[float, ...]]:
        if seed is None:
            return vector.synthetic_vectors(count, dimensions)
        return vector.synthetic_vectors(count, dimensions, seed=seed)

    random_pairs = vector.synthetic_vectors(8, 32, seed="pairs")
    pairs: list[tuple[Any, Any]] = [
        *VECTOR_PAIRS,
        *zip(random_pairs[0::2], random_pairs[1::2], strict=True),
    ]
    points = vector.synthetic_vectors(24, 8, seed="nearest")
    query = vector.synthetic_vectors(1, 8, seed="query")[0]
    ties = [(1.0, 0.0), (0.0, 1.0), (1.0, 0.0), (0.75, 0.75), (2.0, 0.0)]
    kinds: list[Any] = ["cosine", "l2"]
    return {
        "max_dimensions": vector.MAX_DIMENSIONS,
        "synthetic": [_vector_rows(synthetic(*case)) for case in VECTOR_SYNTHETIC],
        # Row 1105 of the default seed draws an all-zero vector, which becomes (1.0,).
        "zero_fallback": _vector_rows(synthetic(1107, 1, None)[1103:]),
        "digests": [
            hashlib.sha256(repr(synthetic(*case)).encode()).hexdigest() for case in VECTOR_DIGESTS
        ],
        "invalid": [_vector_outcome(name, args) for name, args in VECTOR_INVALID],
        # [cosine, l2] as repr; any kind but "cosine" is L2.
        "distances": [
            [repr(vector.cosine_distance(a, b)), repr(vector.l2_distance(a, b))] for a, b in pairs
        ],
        "dispatch": [repr(vector.distance(kind, *pairs[2])) for kind in [*kinds, "other"]],
        "nearest": {
            kind: [[index, repr(value)] for index, value in vector.nearest(query, points, 6, kind)]
            for kind in kinds
        },
        "ties": {
            kind: [index for index, _ in vector.nearest((1.0, 0.0), ties, 4, kind)]
            for kind in kinds
        },
    }


def _settings_reports(root: Path) -> dict[str, Any]:
    """Every settings report above; ``root`` is an empty directory for the file cases."""
    for name in ("tidb", "mongodb", "gcp", "neon"):
        (root / name).mkdir()
    return {
        "tidb": {name: _tidb_report(*case) for name, case in TIDB_CASES.items()},
        "tidb_default_database": {
            name: _tidb_report(*case) for name, case in TIDB_DEFAULT_DATABASE_CASES.items()
        },
        "tidb_files": _tidb_files_report(root / "tidb"),
        "tidb_helpers": [
            [tidb.cloud_region(host) for host in TIDB_HOSTS],
            [tidb.mask_user(user) for user in TIDB_USERS],
            [tidb.user_prefix(user) for user in TIDB_USERS],
        ],
        "mongodb": {
            name: _report(_mongo_render, mongodb.resolve_mongodb, environ=environ, **options)
            for name, (environ, options) in MONGO_CASES.items()
        },
        "mongodb_atlas": {
            name: _report(
                lambda api: None if api is None else api.describe(),
                mongodb.resolve_atlas_api,
                environ=environ,
            )
            for name, environ in MONGO_ATLAS_CASES.items()
        },
        "mongodb_files": _mongo_files_report(root / "mongodb"),
        "motherduck": {
            name: _report(_motherduck_render, motherduck.resolve_motherduck, environ=environ)
            for name, environ in MOTHERDUCK_CASES.items()
        },
        "motherduck_uris": [_motherduck_uri_report(uri) for uri in MOTHERDUCK_URIS],
        "motherduck_expiry": {
            name: _motherduck_expiry(token) for name, token in MOTHERDUCK_EXPIRY_TOKENS.items()
        },
        "motherduck_target": {
            name: _report(list, motherduck.resolve_target, environ=environ)
            for name, environ in MOTHERDUCK_TARGETS.items()
        },
        "gcp": {
            name: _report(_gcp_render, getattr(gcp, f"resolve_{resolver}"), environ=environ)
            for name, (resolver, environ) in GCP_CASES.items()
        },
        "gcp_files": _gcp_files_report(root / "gcp"),
        "neon": {name: _neon_report(root / "neon", name) for name in NEON_FILES},
    }


LAB_DEFAULT_DATABASE = "data_platform_lab"
"""The lab's TiDB ``DEFAULT_DATABASE`` at the source commit; here it is ``None``."""

# Frozen from the lab: _settings_reports(...) and _vector_reports() at SOURCE_COMMIT.
SETTINGS_REPORTS: dict[str, Any] = {
    "tidb": {
        "cloud-writer": {
            "provider": "tidb-starter",
            "role": "writer",
            "host": "tidb-cloud",
            "region": "aws:example-region-1",
            "port": 4000,
            "database": "example_db",
            "user": "***.dpl_writer",
            "tls": {
                "enabled": True,
                "verify_cert": True,
                "verify_identity": True,
                "ca": "system trust store",
            },
            "sources": {
                "TIDB_HOST": "process environment",
                "TIDB_PORT": "process environment",
                "TIDB_DATABASE": "process environment",
                "TIDB_WRITER_USER": "process environment",
            },
        },
        "cloud-alicloud-dev": {
            "provider": "tidb-starter",
            "role": "reader",
            "host": "tidb-cloud",
            "region": "alicloud:example-region-2",
            "port": 4000,
            "database": "example_db",
            "user": "***.dpl_reader",
            "tls": {
                "enabled": True,
                "verify_cert": True,
                "verify_identity": True,
                "ca": "system trust store",
            },
            "sources": {
                "TIDB_HOST": "process environment",
                "TIDB_DATABASE": "process environment",
                "TIDB_READER_USER": "process environment",
            },
        },
        "other-host": {
            "provider": "tidb-starter",
            "role": "reader",
            "host": "other",
            "region": None,
            "port": 3306,
            "database": "example_db",
            "user": "***",
            "tls": {
                "enabled": True,
                "verify_cert": True,
                "verify_identity": True,
                "ca": "system trust store",
            },
            "sources": {
                "TIDB_HOST": "process environment",
                "TIDB_PORT": "process environment",
                "TIDB_DATABASE": "process environment",
                "TIDB_READER_USER": "process environment",
            },
        },
        "loopback-without-tls": {
            "provider": "tidb-starter",
            "role": "reader",
            "host": "loopback",
            "region": None,
            "port": 4000,
            "database": "example_db",
            "user": "***",
            "tls": {
                "enabled": False,
                "verify_cert": False,
                "verify_identity": False,
                "ca": "system trust store",
            },
            "sources": {
                "TIDB_HOST": "process environment",
                "TIDB_PORT": "process environment",
                "TIDB_DATABASE": "process environment",
                "TIDB_SSL_VERIFY_CERT": "process environment",
                "TIDB_SSL_VERIFY_IDENTITY": "process environment",
                "TIDB_READER_USER": "process environment",
            },
        },
        "loopback-with-tls": {
            "provider": "tidb-starter",
            "role": "writer",
            "host": "loopback",
            "region": None,
            "port": 4000,
            "database": "example_db",
            "user": "***",
            "tls": {
                "enabled": True,
                "verify_cert": True,
                "verify_identity": True,
                "ca": "system trust store",
            },
            "sources": {
                "TIDB_HOST": "process environment",
                "TIDB_PORT": "process environment",
                "TIDB_DATABASE": "process environment",
                "TIDB_SSL_VERIFY_CERT": "process environment",
                "TIDB_WRITER_USER": "process environment",
            },
        },
        "writer-pair-missing": {
            "error": "TiDB settings for the writer role are incomplete or invalid.",
            "missing": ["TIDB_WRITER_USER", "TIDB_WRITER_PASSWORD"],
            "invalid": [],
        },
        "half-set-pair": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "missing": ["TIDB_READER_PASSWORD"],
            "invalid": [],
        },
        "administrator-as-writer": {
            "error": "TiDB settings for the writer role are incomplete or invalid.",
            "missing": [],
            "invalid": ["TIDB_WRITER_USER"],
        },
        "remote-tls-off": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "missing": [],
            "invalid": ["TIDB_SSL_VERIFY_CERT", "TIDB_SSL_VERIFY_IDENTITY"],
        },
        "cloud-user-without-prefix": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "missing": [],
            "invalid": ["TIDB_READER_USER"],
        },
        "missing-ca-file": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "missing": [],
            "invalid": ["TIDB_CA_PATH"],
        },
        "many-problems": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "missing": ["TIDB_READER_USER"],
            "invalid": ["TIDB_HOST", "TIDB_PORT", "TIDB_DATABASE", "TIDB_SSL_VERIFY_CERT"],
        },
    },
    "tidb_default_database": {
        "default-database": {
            "provider": "tidb-starter",
            "role": "reader",
            "host": "tidb-cloud",
            "region": "aws:example-region-1",
            "port": 4000,
            "database": "data_platform_lab",
            "user": "***.dpl_reader",
            "tls": {
                "enabled": True,
                "verify_cert": True,
                "verify_identity": True,
                "ca": "system trust store",
            },
            "sources": {
                "TIDB_HOST": "process environment",
                "TIDB_PORT": "process environment",
                "TIDB_READER_USER": "process environment",
            },
        },
        "default-database-and-port": {
            "provider": "tidb-starter",
            "role": "admin",
            "host": "tidb-cloud",
            "region": "aws:example-region-1",
            "port": 4000,
            "database": "data_platform_lab",
            "user": "***.root",
            "tls": {
                "enabled": True,
                "verify_cert": True,
                "verify_identity": True,
                "ca": "system trust store",
            },
            "sources": {"TIDB_HOST": "process environment", "TIDB_USER": "process environment"},
        },
        "nothing-set": {
            "error": "TiDB settings for the reader role are incomplete or invalid.",
            "missing": ["TIDB_HOST", "TIDB_READER_USER", "TIDB_READER_PASSWORD"],
            "invalid": [],
        },
    },
    "tidb_files": {
        "describe": {
            "provider": "tidb-starter",
            "role": "reader",
            "host": "tidb-cloud",
            "region": "aws:example-region-1",
            "port": 4000,
            "database": "example_override",
            "user": "***.dpl_reader",
            "tls": {
                "enabled": True,
                "verify_cert": True,
                "verify_identity": True,
                "ca": "example-ca.pem",
            },
            "sources": {
                "TIDB_HOST": ".env.tidb",
                "TIDB_PORT": ".env.tidb",
                "TIDB_DATABASE": "process environment",
                "TIDB_CA_PATH": ".env.tidb",
                "TIDB_READER_USER": ".env.tidb",
            },
        },
        "password_from_local_file": True,
    },
    "tidb_helpers": [
        ["aws:example-region-1", "alicloud:example-region-2", None, None, None, None],
        ["***.dpl_writer", "***", "***", "***", "***", "***"],
        ["Ab12Cd34Ef56Gh7", None, None, None, None, None],
    ],
    "mongodb": {
        "canonical": {
            "describe": {
                "provider": "mongodb-atlas",
                "deployment": "atlas",
                "cluster": "example-cluster",
                "host": "atlas-srv",
                "database": "example_db",
                "user": "***",
                "tls": True,
                "uri_source": "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD",
                "sources": {
                    "MONGODB_HOST": "process environment",
                    "MONGODB_USERNAME": "process environment",
                    "MONGODB_DATABASE": "process environment",
                    "MONGODB_CLUSTER": "process environment",
                    "MONGODB_URI": "process environment",
                },
                "legacy_settings": [],
            },
            "client_options": {
                "connectTimeoutMS": 10000,
                "serverSelectionTimeoutMS": 10000,
                "socketTimeoutMS": 30000,
                "maxPoolSize": 10,
                "appname": "example-cluster",
                "retryWrites": True,
                "retryReads": True,
                "w": "majority",
            },
            "uri": "mongodb+srv://dpl_user:<password>@example-cluster.ab12cd.mongodb.net/",
        },
        "canonical-tuned-without-cluster": {
            "describe": {
                "provider": "mongodb-atlas",
                "deployment": "atlas",
                "cluster": None,
                "host": "atlas-srv",
                "database": "example_db",
                "user": "***",
                "tls": True,
                "uri_source": "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD",
                "sources": {
                    "MONGODB_HOST": "process environment",
                    "MONGODB_USERNAME": "process environment",
                    "MONGODB_DATABASE": "process environment",
                    "MONGODB_URI": "process environment",
                },
                "legacy_settings": [],
            },
            "client_options": {
                "connectTimeoutMS": 5000,
                "serverSelectionTimeoutMS": 5000,
                "socketTimeoutMS": 600000,
                "maxPoolSize": 1,
                "appname": "data-platform-lab",
                "retryWrites": True,
                "retryReads": True,
                "w": "majority",
            },
            "uri": "mongodb+srv://dpl_user:<password>@example-cluster.ab12cd.mongodb.net/",
        },
        "canonical-with-agreeing-legacy": {
            "describe": {
                "provider": "mongodb-atlas",
                "deployment": "atlas",
                "cluster": "example-cluster",
                "host": "atlas-srv",
                "database": "example_db",
                "user": "***",
                "tls": True,
                "uri_source": "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD",
                "sources": {
                    "MONGODB_HOST": "process environment",
                    "MONGODB_USERNAME": "process environment",
                    "MONGODB_DATABASE": "process environment",
                    "MONGODB_CLUSTER": "process environment",
                    "MONGODB_URI": "process environment",
                    "ONS_PAY_MONGODB_URI": "process environment",
                    "ONS_PAY_MONGODB_DATABASE": "process environment",
                },
                "legacy_settings": ["ONS_PAY_MONGODB_URI", "ONS_PAY_MONGODB_DATABASE"],
            },
            "client_options": {
                "connectTimeoutMS": 10000,
                "serverSelectionTimeoutMS": 10000,
                "socketTimeoutMS": 30000,
                "maxPoolSize": 10,
                "appname": "example-cluster",
                "retryWrites": True,
                "retryReads": True,
                "w": "majority",
            },
            "uri": "mongodb+srv://dpl_user:<password>@example-cluster.ab12cd.mongodb.net/",
        },
        "literal-only": {
            "describe": {
                "provider": "mongodb-atlas",
                "deployment": "atlas",
                "cluster": None,
                "host": "atlas-srv",
                "database": "example_db",
                "user": "***",
                "tls": True,
                "uri_source": "MONGODB_URI",
                "sources": {"MONGODB_URI": "process environment"},
                "legacy_settings": [],
            },
            "client_options": {
                "connectTimeoutMS": 10000,
                "serverSelectionTimeoutMS": 10000,
                "socketTimeoutMS": 30000,
                "maxPoolSize": 10,
                "appname": "data-platform-lab",
                "retryWrites": True,
                "retryReads": True,
                "w": "majority",
            },
            "uri": "mongodb+srv://dpl_user:<password>@example-cluster.ab12cd.mongodb.net/example_db?retryWrites=true",
        },
        "legacy-local": {
            "describe": {
                "provider": "mongodb",
                "deployment": "local",
                "cluster": None,
                "host": "local",
                "database": "local_test",
                "user": None,
                "tls": False,
                "uri_source": "ONS_PAY_MONGODB_URI",
                "sources": {
                    "ONS_PAY_MONGODB_URI": "process environment",
                    "ONS_PAY_MONGODB_DATABASE": "process environment",
                },
                "legacy_settings": ["ONS_PAY_MONGODB_URI", "ONS_PAY_MONGODB_DATABASE"],
            },
            "client_options": {
                "connectTimeoutMS": 10000,
                "serverSelectionTimeoutMS": 10000,
                "socketTimeoutMS": 30000,
                "maxPoolSize": 10,
                "appname": "data-platform-lab",
                "retryWrites": True,
                "retryReads": True,
                "w": "majority",
            },
            "uri": "mongodb://127.0.0.1:27017",
        },
        "compose-service": {
            "describe": {
                "provider": "mongodb",
                "deployment": "local",
                "cluster": None,
                "host": "local",
                "database": "example_db",
                "user": None,
                "tls": False,
                "uri_source": "MONGODB_URI",
                "sources": {"MONGODB_URI": "process environment"},
                "legacy_settings": [],
            },
            "client_options": {
                "connectTimeoutMS": 10000,
                "serverSelectionTimeoutMS": 10000,
                "socketTimeoutMS": 30000,
                "maxPoolSize": 10,
                "appname": "data-platform-lab",
                "retryWrites": True,
                "retryReads": True,
                "w": "majority",
            },
            "uri": "mongodb://mongodb:27017/example_db?tls=true",
        },
        "nothing-set": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": ["MONGODB_HOST", "MONGODB_USERNAME", "MONGODB_PASSWORD", "MONGODB_DATABASE"],
            "invalid": [],
        },
        "unknown-template-reference": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_URI"],
        },
        "literal-other-host": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_URI"],
        },
        "literal-other-database": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_DATABASE", "MONGODB_URI"],
        },
        "legacy-other-user": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["ONS_PAY_MONGODB_URI"],
        },
        "legacy-other-database": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_DATABASE", "ONS_PAY_MONGODB_DATABASE"],
        },
        "legacy-refused": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": ["MONGODB_HOST", "MONGODB_USERNAME", "MONGODB_PASSWORD"],
            "invalid": ["ONS_PAY_MONGODB_URI"],
        },
        "half-set-credentials": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": ["MONGODB_PASSWORD"],
            "invalid": [],
        },
        "reserved-database": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_DATABASE"],
        },
        "not-an-atlas-host": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_HOST"],
        },
        "malformed-cluster-and-numbers": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_CLUSTER", "MONGODB_CONNECT_TIMEOUT_MS", "MONGODB_MAX_POOL_SIZE"],
        },
        "atlas-without-tls": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_URI"],
        },
        "unknown-host": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["MONGODB_URI"],
        },
        "local-refused-when-atlas-required": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["ONS_PAY_MONGODB_URI"],
        },
        "malformed-uri": {
            "error": "MongoDB settings are incomplete, invalid or conflicting.",
            "missing": ["MONGODB_HOST", "MONGODB_USERNAME", "MONGODB_PASSWORD"],
            "invalid": ["MONGODB_URI"],
        },
    },
    "mongodb_atlas": {
        "complete": {"project_id": "configured", "cluster": "example-cluster", "client": "***"},
        "nothing-set": None,
        "project-only": {
            "error": "Atlas Administration API settings are incomplete or invalid.",
            "missing": [
                "MONGODB_ATLAS_CLIENT_ID",
                "MONGODB_ATLAS_CLIENT_SECRET",
                "MONGODB_CLUSTER",
            ],
            "invalid": [],
        },
        "malformed": {
            "error": "Atlas Administration API settings are incomplete or invalid.",
            "missing": [],
            "invalid": [
                "MONGODB_ATLAS_PROJECT_ID",
                "MONGODB_ATLAS_CLIENT_SECRET",
                "MONGODB_CLUSTER",
            ],
        },
    },
    "mongodb_files": {
        "provider": "mongodb-atlas",
        "deployment": "atlas",
        "cluster": "example-cluster",
        "host": "atlas-srv",
        "database": "example_override",
        "user": "***",
        "tls": True,
        "uri_source": "MONGODB_HOST + MONGODB_USERNAME + MONGODB_PASSWORD",
        "sources": {
            "MONGODB_HOST": ".env.mongodb",
            "MONGODB_USERNAME": ".env.mongodb",
            "MONGODB_DATABASE": "process environment",
            "MONGODB_CLUSTER": ".env.mongodb",
            "MONGODB_URI": ".env.mongodb",
        },
        "legacy_settings": [],
    },
    "motherduck": {
        "complete": {
            "describe": {
                "provider": "motherduck",
                "organization": "example_org",
                "database": "example_db",
                "schema": "main",
                "token": "***",
                "token_expiry": {"status": "unknown", "expires_at": None},
                "sources": {
                    "MOTHERDUCK_TOKEN": "process environment",
                    "MOTHERDUCK_ORGANIZATION": "process environment",
                    "MOTHERDUCK_DATABASE": "process environment",
                    "MOTHERDUCK_SCHEMA": "process environment",
                },
            },
            "uris": ["md:example_db?saas_mode=true", "md:example_db", "md:?saas_mode=true", "md:"],
            "connection_config": {
                "motherduck_token": "<token>",
                "custom_user_agent": "data-platform-lab",
            },
            "token_in_config": True,
        },
        "defaults-with-expiring-token": {
            "describe": {
                "provider": "motherduck",
                "organization": None,
                "database": "example_db",
                "schema": "main",
                "token": "***",
                "token_expiry": {"status": "expires", "expires_at": "2030-03-17T17:46:40+00:00"},
                "sources": {
                    "MOTHERDUCK_TOKEN": "process environment",
                    "MOTHERDUCK_DATABASE": "process environment",
                },
            },
            "uris": ["md:example_db?saas_mode=true", "md:example_db", "md:?saas_mode=true", "md:"],
            "connection_config": {
                "motherduck_token": "<token>",
                "custom_user_agent": "data-platform-lab",
            },
            "token_in_config": True,
        },
        "literal-uri": {
            "describe": {
                "provider": "motherduck",
                "organization": "example_org",
                "database": "example_db",
                "schema": "main",
                "token": "***",
                "token_expiry": {"status": "unknown", "expires_at": None},
                "sources": {
                    "MOTHERDUCK_TOKEN": "process environment",
                    "MOTHERDUCK_ORGANIZATION": "process environment",
                    "MOTHERDUCK_DATABASE": "process environment",
                    "MOTHERDUCK_SCHEMA": "process environment",
                    "MOTHERDUCK_URI": "process environment",
                },
            },
            "uris": ["md:example_db?saas_mode=true", "md:example_db", "md:?saas_mode=true", "md:"],
            "connection_config": {
                "motherduck_token": "<token>",
                "custom_user_agent": "data-platform-lab",
            },
            "token_in_config": True,
        },
        "token-missing": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": ["MOTHERDUCK_TOKEN"],
            "invalid": [],
        },
        "token-malformed": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_TOKEN"],
        },
        "database-reserved": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_DATABASE"],
        },
        "database-as-uri": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_DATABASE"],
        },
        "schema-reserved": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_SCHEMA"],
        },
        "organization-malformed": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_ORGANIZATION"],
        },
        "everything-missing": {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": ["MOTHERDUCK_TOKEN", "MOTHERDUCK_DATABASE"],
            "invalid": [],
        },
    },
    "motherduck_uris": [
        "md:example_db?saas_mode=true",
        "md:example_db?saas_mode=true",
        "md:example_db?saas_mode=true",
        "md:example_db?saas_mode=true",
        "md:example_db?saas_mode=true",
        {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_URI"],
        },
        {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_URI"],
        },
        {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_URI"],
        },
        {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_URI"],
        },
        {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_URI"],
        },
        {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_URI"],
        },
        {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_URI"],
        },
        {
            "error": "MotherDuck settings are incomplete, invalid or unsafe.",
            "missing": [],
            "invalid": ["MOTHERDUCK_URI"],
        },
    ],
    "motherduck_expiry": {
        "expiring": {"status": "expires", "expires_at": "2030-03-17T17:46:40+00:00"},
        "without-expiry": {"status": "no-expiry-claim", "expires_at": None},
        "text-expiry": {"status": "unknown", "expires_at": None},
        "boolean-expiry": {"status": "unknown", "expires_at": None},
        "float-expiry": {"status": "unknown", "expires_at": None},
        "overflowing-expiry": {"status": "unknown", "expires_at": None},
        "list-claims": {"status": "unknown", "expires_at": None},
        "not-a-jwt": {"status": "unknown", "expires_at": None},
    },
    "motherduck_target": {
        "database-and-schema": ["example_db", "Analytics"],
        "nothing-set": {
            "error": "The MotherDuck target is incomplete or invalid.",
            "missing": ["MOTHERDUCK_DATABASE"],
            "invalid": [],
        },
        "reserved": {
            "error": "The MotherDuck target is incomplete or invalid.",
            "missing": [],
            "invalid": ["MOTHERDUCK_DATABASE", "MOTHERDUCK_SCHEMA"],
        },
    },
    "gcp": {
        "project-explicit-policy": {
            "describe": {
                "project": "example-project-1",
                "project_number": "123456789012",
                "auth_mode": "workload-identity",
                "allow_billing": True,
                "allow_billing_note": "application policy, not a Google Cloud spending limit",
            }
        },
        "project-missing": {
            "error": "Google Cloud project settings are incomplete or invalid.",
            "missing": ["GOOGLE_CLOUD_PROJECT", "GOOGLE_CLOUD_PROJECT_NUMBER"],
            "invalid": [],
        },
        "project-malformed": {
            "error": "Google Cloud project settings are incomplete or invalid.",
            "missing": [],
            "invalid": [
                "GOOGLE_CLOUD_PROJECT",
                "GOOGLE_CLOUD_PROJECT_NUMBER",
                "GCP_AUTH_MODE",
                "GCP_ALLOW_BILLING",
            ],
        },
        "bigquery-defaults": {
            "describe": {
                "project": "example-project-1",
                "project_number": "123456789012",
                "auth_mode": "adc",
                "allow_billing": False,
                "allow_billing_note": "application policy, not a Google Cloud spending limit",
                "dataset": "example_dataset",
                "location": "US",
                "mode": "sandbox",
                "max_bytes_billed": 10485760,
                "sources": {
                    "GOOGLE_CLOUD_PROJECT": "process environment",
                    "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment",
                    "GCP_AUTH_MODE": "process environment",
                    "GCP_ALLOW_BILLING": "process environment",
                    "BIGQUERY_DATASET": "process environment",
                    "BIGQUERY_LOCATION": "process environment",
                },
            },
            "dataset_ref": "example-project-1.example_dataset",
            "sandbox": True,
        },
        "bigquery-standard": {
            "describe": {
                "project": "example-project-1",
                "project_number": "123456789012",
                "auth_mode": "adc",
                "allow_billing": True,
                "allow_billing_note": "application policy, not a Google Cloud spending limit",
                "dataset": "example_dataset",
                "location": "europe-west2",
                "mode": "standard",
                "max_bytes_billed": 1099511627776,
                "sources": {
                    "GOOGLE_CLOUD_PROJECT": "process environment",
                    "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment",
                    "GCP_AUTH_MODE": "process environment",
                    "GCP_ALLOW_BILLING": "process environment",
                    "BIGQUERY_DATASET": "process environment",
                    "BIGQUERY_LOCATION": "process environment",
                    "BIGQUERY_MODE": "process environment",
                    "BIGQUERY_MAX_BYTES_BILLED": "process environment",
                },
            },
            "dataset_ref": "example-project-1.example_dataset",
            "sandbox": False,
        },
        "bigquery-standard-without-billing": {
            "error": "BigQuery settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["BIGQUERY_MODE", "GCP_ALLOW_BILLING"],
        },
        "bigquery-malformed": {
            "error": "BigQuery settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": [
                "BIGQUERY_DATASET",
                "BIGQUERY_LOCATION",
                "BIGQUERY_MODE",
                "BIGQUERY_MAX_BYTES_BILLED",
            ],
        },
        "bigquery-zero-bytes": {
            "error": "BigQuery settings are incomplete, invalid or conflicting.",
            "missing": [],
            "invalid": ["BIGQUERY_MAX_BYTES_BILLED"],
        },
        "firestore-blank-database": {
            "describe": {
                "project": "example-project-1",
                "project_number": "123456789012",
                "auth_mode": "adc",
                "allow_billing": False,
                "allow_billing_note": "application policy, not a Google Cloud spending limit",
                "database": "(default)",
                "location": "nam5",
                "sources": {
                    "GOOGLE_CLOUD_PROJECT": "process environment",
                    "GOOGLE_CLOUD_PROJECT_NUMBER": "process environment",
                    "GCP_AUTH_MODE": "process environment",
                    "GCP_ALLOW_BILLING": "process environment",
                    "FIRESTORE_LOCATION": "process environment",
                },
            }
        },
        "firestore-malformed": {
            "error": "Firestore settings are incomplete or invalid.",
            "missing": [],
            "invalid": ["FIRESTORE_DATABASE", "FIRESTORE_LOCATION"],
        },
        "firestore-location-missing": {
            "error": "Firestore settings are incomplete or invalid.",
            "missing": ["FIRESTORE_LOCATION"],
            "invalid": [],
        },
        "federation": {
            "describe": {
                "provider": "projects/123456789012/locations/global/workloadIdentityPools/example-pool/providers/example-provider",  # noqa: E501
                "service_account": "example-ci@example-project-1.iam.gserviceaccount.com",
            },
            "pool": "example-pool",
            "provider_id": "example-provider",
        },
        "federation-other-project-number": {
            "error": "Workload Identity Federation settings are incomplete or conflicting.",
            "missing": [],
            "invalid": ["GCP_WORKLOAD_IDENTITY_PROVIDER", "GOOGLE_CLOUD_PROJECT_NUMBER"],
        },
        "federation-other-project": {
            "error": "Workload Identity Federation settings are incomplete or conflicting.",
            "missing": [],
            "invalid": ["GCP_SERVICE_ACCOUNT", "GOOGLE_CLOUD_PROJECT"],
        },
        "federation-malformed": {
            "error": "Workload Identity Federation settings are incomplete or conflicting.",
            "missing": [],
            "invalid": ["GCP_WORKLOAD_IDENTITY_PROVIDER", "GCP_SERVICE_ACCOUNT"],
        },
        "federation-missing": {
            "error": "Workload Identity Federation settings are incomplete or conflicting.",
            "missing": ["GCP_WORKLOAD_IDENTITY_PROVIDER", "GCP_SERVICE_ACCOUNT"],
            "invalid": [],
        },
        "inactive": {
            "describe": {
                "gcs": {"status": "inactive", "bucket": "example-bucket", "location": "us-east1"},
                "biglake": {"status": "inactive", "catalog": "example_catalog"},
                "pubsub": {"status": "inactive", "topic": "example-topic"},
            }
        },
        "inactive-malformed": {
            "error": "Inactive Google Cloud service settings are invalid.",
            "missing": [],
            "invalid": ["GCS_BUCKET", "GCS_LOCATION", "PUBSUB_TOPIC"],
        },
    },
    "gcp_files": {
        "describe": {
            "project": "example-project-1",
            "project_number": "123456789012",
            "auth_mode": "adc",
            "allow_billing": True,
            "allow_billing_note": "application policy, not a Google Cloud spending limit",
            "database": "example-db",
            "location": "nam5",
            "sources": {
                "GOOGLE_CLOUD_PROJECT": ".env.gcp",
                "GOOGLE_CLOUD_PROJECT_NUMBER": ".env.gcp",
                "GCP_ALLOW_BILLING": "process environment",
                "FIRESTORE_DATABASE": ".env.local",
                "FIRESTORE_LOCATION": ".env.gcp",
            },
        },
        "credential_like_names": ["GCP_PRIVATE_KEY", "GOOGLE_APPLICATION_CREDENTIALS"],
        "credential_like_names_without_root": [],
    },
    "neon": {
        "both-urls": [
            ["DATABASE_URL_UNPOOLED", "postgresql://db.example.org/direct"],
            ["DATABASE_URL", "postgresql://db.example.org/pooled"],
        ],
        "pooled-only": [["DATABASE_URL", "postgresql://db.example.org/pooled"]],
        "no-urls": [],
        "missing": ["Cannot read the selected Neon environment file.", True],
        "unterminated": [
            "Invalid Neon environment file: .env.unterminated:1: unterminated quoted value.",
            True,
        ],
        "duplicate": [
            "Invalid Neon environment file: .env.duplicate:2: duplicate setting DATABASE_URL.",
            True,
        ],
        "export-prefix": [["DATABASE_URL", "x"]],
    },
}
VECTOR_REPORTS: dict[str, Any] = {
    "max_dimensions": 16383,
    "synthetic": [
        [[974]],
        [[974, 809, 584, -848], [487, 272, -361, 905], [-76, 536, -4, 287]],
        [
            [518, 702, 85, -291, 625, 378, -280, -630],
            [490, 340, 561, -11, 909, 919, -534, -289],
            [683, 191, 183, -432, 661, 1007, -197, -992],
            [-463, 38, 663, 328, 604, -971, -768, -1020],
        ],
        [[372, 226, 345], [514, 464, 658]],
        [[417, 331, -150, 1004, 861], [-486, -230, -404, -541, 351]],
    ],
    "zero_fallback": [[-8], [-310], [1024], [462]],
    "digests": [
        "a4bed6825e4a4c89b02b2694e1bfd08290245ef1f859ea8bc9ad7c6bc4405bb0",
        "bf5c188f05f5c1eb855cbf22d413a93e0af2547486b738e49f6fd08ce6168885",
        "5c1f7f9b7295c0f9195e4c57798fcb53ed929f7f0e8de5dbb15f374adce04e2b",
    ],
    "invalid": [
        ["ValueError", "count must be 1 to 100000."],
        ["ValueError", "count must be 1 to 100000."],
        ["ValueError", "Dimensions must be 1 to 16383."],
        ["ValueError", "Dimensions must be 1 to 16383."],
        ["ValueError", "Dimensions must be 1 to 16383."],
        ["ValueError", "Dimensions must be 1 to 16383."],
        ["ok", 16383],
        ["ValueError", "A vector needs 1 to 16383 dimensions."],
        ["ok", [1.0, 2.5, -0.0]],
        ["ValueError", "Vector components must be finite."],
        ["ValueError", "Vector components must be finite."],
        ["ValueError", "Vector components must be numbers."],
        ["ValueError", "Vector components must be numbers."],
        ["ValueError", "A vector needs 1 to 16383 dimensions."],
        ["ValueError", "Cosine distance is undefined for a zero vector."],
        ["ValueError", "Vectors differ in dimension."],
        ["ValueError", "Vectors differ in dimension."],
        ["ValueError", "k must be between 1 and the number of vectors."],
        ["ValueError", "k must be between 1 and the number of vectors."],
    ],
    "distances": [
        ["1.0", "1.4142135623730951"],
        ["2.220446049250313e-16", "1.4142135623730951"],
        ["1.7142857142857144", "6.928203230275509"],
        ["1.7816856988743053", "2.2672946434021317"],
        ["1.31260429915366", "5.441149309148147"],
        ["1.0339252294252455", "4.67634690001551"],
        ["1.1019774797964683", "4.616686592104957"],
        ["0.9951122021453269", "4.247705401146218"],
    ],
    "dispatch": ["1.7142857142857144", "6.928203230275509", "6.928203230275509"],
    "nearest": {
        "cosine": [
            [4, "0.4147468691918358"],
            [20, "0.5866387738120671"],
            [18, "0.5998163691668238"],
            [22, "0.6651398156631698"],
            [23, "0.6896650739425996"],
            [6, "0.7294173406078871"],
        ],
        "l2": [
            [4, "1.5679902322815258"],
            [6, "1.5825058966793464"],
            [20, "1.6127287354989988"],
            [22, "1.6455504097787605"],
            [23, "1.6846022981564823"],
            [18, "1.6943947553731784"],
        ],
    },
    "ties": {"cosine": [0, 2, 4, 3], "l2": [0, 2, 3, 4]},
}


def _frozen(actual: object, expected: object) -> None:
    """Equal as the JSON the lab prints: values, key order, and the sign of zero."""
    assert json.loads(json.dumps(actual)) == expected
    assert json.dumps(actual) == json.dumps(expected)


@pytest.fixture(scope="module")
def settings_reports(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """The reports of this package's own code, with its public TiDB default (``None``)."""
    assert tidb.DEFAULT_DATABASE is None
    return _settings_reports(tmp_path_factory.mktemp("settings"))


@pytest.mark.parametrize("group", sorted(set(SETTINGS_REPORTS) - {"tidb_default_database"}))
def test_settings_reports_are_frozen(settings_reports: dict[str, Any], group: str) -> None:
    _frozen(settings_reports[group], SETTINGS_REPORTS[group])


def test_tidb_default_database_reports_match_the_lab_in_lab_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the lab's default set, as the lab will set it, the output is the lab's own."""
    monkeypatch.setattr(tidb, "DEFAULT_DATABASE", LAB_DEFAULT_DATABASE)
    reports = {name: _tidb_report(*case) for name, case in TIDB_DEFAULT_DATABASE_CASES.items()}
    _frozen(reports, SETTINGS_REPORTS["tidb_default_database"])


# Without a default, the same environments name TIDB_DATABASE as missing: (role, missing).
TIDB_WITHOUT_DEFAULT: dict[str, tuple[str, list[str]]] = {
    "default-database": ("reader", ["TIDB_DATABASE"]),
    "default-database-and-port": ("admin", ["TIDB_DATABASE"]),
    "nothing-set": (
        "reader",
        ["TIDB_HOST", "TIDB_DATABASE", "TIDB_READER_USER", "TIDB_READER_PASSWORD"],
    ),
}


def test_without_a_default_tidb_database_is_reported_missing(
    settings_reports: dict[str, Any],
) -> None:
    """The one deliberate difference from the lab: its default database is not built in."""
    assert set(TIDB_WITHOUT_DEFAULT) == set(TIDB_DEFAULT_DATABASE_CASES)
    for name, (role, missing) in TIDB_WITHOUT_DEFAULT.items():
        expected = {
            "error": f"TiDB settings for the {role} role are incomplete or invalid.",
            "missing": missing,
            "invalid": [],
        }
        _frozen(settings_reports["tidb_default_database"][name], expected)


def test_vector_reports_are_frozen() -> None:
    _frozen(_vector_reports(), VECTOR_REPORTS)


def test_every_settings_case_is_frozen() -> None:
    assert set(SETTINGS_REPORTS["tidb"]) == set(TIDB_CASES)
    assert set(SETTINGS_REPORTS["tidb_default_database"]) == set(TIDB_DEFAULT_DATABASE_CASES)
    assert set(SETTINGS_REPORTS["mongodb"]) == set(MONGO_CASES)
    assert set(SETTINGS_REPORTS["mongodb_atlas"]) == set(MONGO_ATLAS_CASES)
    assert set(SETTINGS_REPORTS["motherduck"]) == set(MOTHERDUCK_CASES)
    assert len(SETTINGS_REPORTS["motherduck_uris"]) == len(MOTHERDUCK_URIS)
    assert set(SETTINGS_REPORTS["motherduck_expiry"]) == set(MOTHERDUCK_EXPIRY_TOKENS)
    assert set(SETTINGS_REPORTS["motherduck_target"]) == set(MOTHERDUCK_TARGETS)
    assert set(SETTINGS_REPORTS["gcp"]) == set(GCP_CASES)
    assert set(SETTINGS_REPORTS["neon"]) == set(NEON_FILES)


# Kafka streaming and PostgreSQL run metadata.
#
# The scenarios below drive streaming.kafka and relational.postgresql.run_metadata against
# recording stand-ins for the confluent_kafka module and for psycopg and its connection. Each case
# is a log, in order, of every call the adapter makes on the stand-ins (arguments shown by repr)
# and of what each step returned or raised. The same code was run against the lab's
# broker/kafka.py and metadata/postgres.py at SOURCE_COMMIT, and the logs it produced there are
# frozen in KAFKA_FROZEN and RUN_METADATA_FROZEN.


class _Shown:
    """A recorded value whose ``repr`` is ``text``."""

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return self.text


def _plain(value: Any) -> Any:
    """A call argument as recorded: containers element-wise, callables as a marker."""
    if isinstance(value, _TopicPartition):
        return _Shown(f"TopicPartition({value.topic!r}, {value.partition!r}, {value.offset!r})")
    if isinstance(value, list):
        return [_plain(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_plain(item) for item in value)
    if isinstance(value, dict):
        return {key: _plain(item) for key, item in value.items()}
    if callable(value):
        return _Shown("<callable>")
    return value


def _shown(value: Any) -> str:
    """``repr``, except for objects without one of their own (no memory addresses)."""
    shown = repr(value)
    return f"<{type(value).__name__}>" if shown == object.__repr__(value) else shown


class _Log:
    """Records every call made on a stand-in, and every outcome, in order, as strings.

    ``calls`` keeps the same calls unformatted, as ``(name, args, kwargs)``.
    """

    def __init__(self) -> None:
        self.log: list[str] = []
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []
        self.failures: dict[str, Exception] = {}

    def record(self, name: str, *args: Any, **kwargs: Any) -> None:
        shown = [repr(_plain(item)) for item in args]
        shown += [f"{key}={_plain(item)!r}" for key, item in kwargs.items()]
        self.log.append(f"{name}({', '.join(shown)})")
        self.calls.append((name, args, kwargs))
        failure = self.failures.get(name)
        if failure is not None:
            raise failure

    def step(self, function: Callable[[], Any]) -> Any:
        """Run ``function`` and log what it returned or raised; ``None`` if it raised."""
        try:
            result = function()
        except Exception as error:
            cause = error.__cause__
            raised = f"raised {type(error).__name__}: {error}"
            self.log.append(raised if cause is None else f"{raised} (from {type(cause).__name__})")
            return None
        self.log.append(f"returned {_shown(result)}")
        return result

    def importer(self, provided: object | None) -> Callable[..., Any]:
        """A replacement for the module global ``import_module`` that returns ``provided``."""

        def import_module(*args: Any, **kwargs: Any) -> Any:
            self.record("import_module", *args, **kwargs)
            if provided is None:
                raise ModuleNotFoundError(f"No module named {args[0]!r}")
            return provided

        return import_module


@contextmanager
def _patched(module: Any, import_module: Callable[..., Any]) -> Iterator[None]:
    original = module.import_module
    module.import_module = import_module
    try:
        yield
    finally:
        module.import_module = original


# Kafka: a recording stand-in for the confluent_kafka module.

KAFKA_BOOTSTRAP = "localhost:9092"

PUBLISHED: list[tuple[tuple[Any, ...], dict[str, Any]]] = [
    (("events", b"payload"), {}),
    (("events", b"payload"), {"key": b"key"}),
    (("events", b"payload", b"positional-key"), {}),
    ((" padded ", b""), {}),
    (("sensor-events", b'{"event_id":"e-1","value":1.5}'), {"key": b"e-1"}),
    (("events", b"\x00\x7f\x80\xff"), {"key": b""}),
]
"""Arguments of each ``publish`` call in the ``publish`` scenario."""


class _TopicPartition:
    def __init__(self, topic: str, partition: int, offset: int) -> None:
        self.topic, self.partition, self.offset = topic, partition, offset


class _KafkaMessage:
    def __init__(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: bytes | None,
        value: bytes | bytearray | None,
        error: object | None = None,
    ) -> None:
        self._fields = (topic, partition, offset, key, value, error)

    def topic(self) -> str:
        return self._fields[0]

    def partition(self) -> int:
        return self._fields[1]

    def offset(self) -> int:
        return self._fields[2]

    def key(self) -> bytes | None:
        return self._fields[3]

    def value(self) -> bytes | bytearray | None:
        return self._fields[4]

    def error(self) -> object | None:
        return self._fields[5]


class _FakeKafka(_Log):
    """Producer, Consumer and TopicPartition, recording every call into one log."""

    def __init__(self) -> None:
        super().__init__()
        self.delivery_error: object | None = None
        self.pending = 0
        self.polled: list[_KafkaMessage | None] = []

    def Producer(self, *args: Any, **kwargs: Any) -> _FakeKafka:
        self.record("Producer", *args, **kwargs)
        return self

    def Consumer(self, *args: Any, **kwargs: Any) -> _FakeKafka:
        self.record("Consumer", *args, **kwargs)
        return self

    def TopicPartition(self, *args: Any, **kwargs: Any) -> _TopicPartition:
        self.record("TopicPartition", *args, **kwargs)
        return _TopicPartition(*args, **kwargs)

    def produce(self, *args: Any, **kwargs: Any) -> None:
        self.record("produce", *args, **kwargs)
        kwargs["callback"](self.delivery_error, None)

    def flush(self, *args: Any, **kwargs: Any) -> int:
        self.record("flush", *args, **kwargs)
        return self.pending

    def subscribe(self, *args: Any, **kwargs: Any) -> None:
        self.record("subscribe", *args, **kwargs)

    def poll(self, *args: Any, **kwargs: Any) -> _KafkaMessage | None:
        self.record("poll", *args, **kwargs)
        return self.polled.pop(0) if self.polled else None

    def commit(self, *args: Any, **kwargs: Any) -> None:
        self.record("commit", *args, **kwargs)

    def close(self, *args: Any, **kwargs: Any) -> None:
        self.record("close", *args, **kwargs)


def _kafka_log(
    module: Any,
    act: Callable[[_FakeKafka, Any], Any],
    kafka: _FakeKafka | None = None,
    provided: object | None = "fake",
    bootstrap_servers: str = KAFKA_BOOTSTRAP,
    construction: bool = False,
) -> list[str]:
    """Build a broker over ``provided`` (the fake by default), then run ``act(kafka, broker)``.

    The calls that build a working broker are logged only with ``construction``: the
    ``publish`` and ``consume`` scenarios record them once for all cases.
    """
    kafka = kafka or _FakeKafka()
    module_object = kafka if provided == "fake" else provided
    with _patched(module, kafka.importer(module_object)):
        broker = kafka.step(lambda: module.KafkaEventBroker(bootstrap_servers))
    if broker is not None:
        if not construction:
            kafka.log.clear()
        act(kafka, broker)
    return kafka.log


def _one(act: Callable[[Any], Any]) -> Callable[[_FakeKafka, Any], Any]:
    """A case of a single step."""
    return lambda kafka, broker: kafka.step(lambda: act(broker))


def _after_consuming(act: Callable[[Any], Any]) -> Callable[[_FakeKafka, Any], Any]:
    """A case that consumes one message first."""

    def run(kafka: _FakeKafka, broker: Any) -> None:
        kafka.step(lambda: broker.consume_one("events", "example-group"))
        kafka.step(lambda: act(broker))

    return run


def kafka_publish(module: Any) -> dict[str, list[str]]:
    """Producer configuration and the exact produce and flush calls of each publish."""

    def publish_all(kafka: _FakeKafka, broker: Any) -> None:
        for args, kwargs in PUBLISHED:
            kafka.step(partial(broker.publish, *args, **kwargs))
        kafka.step(broker.close)

    return {"publish": _kafka_log(module, publish_all, construction=True)}


def kafka_consume(module: Any) -> dict[str, list[str]]:
    """Consumer configuration, poll timeouts, the messages built and the offsets committed."""
    kafka = _FakeKafka()
    kafka.polled = [
        _KafkaMessage("events", 3, 41, b"k", b"v"),
        None,
        _KafkaMessage("other-events", 0, 0, None, bytearray(b"from-bytearray")),
    ]

    def consume_all(kafka: _FakeKafka, broker: Any) -> None:
        kafka.step(lambda: broker.consume_one("events", "example-group"))
        kafka.step(lambda: broker.acknowledge(module.BrokerMessage("events", 3, 41, b"k", b"v")))
        kafka.step(lambda: broker.consume_one("events", "example-group", 2.5))
        last = kafka.step(
            lambda: broker.consume_one("other-events", "another-group", timeout_seconds=0.5)
        )
        kafka.step(lambda: broker.acknowledge(last))
        kafka.step(broker.close)
        kafka.step(lambda: broker.acknowledge(last))

    return {"consume": _kafka_log(module, consume_all, kafka, construction=True)}


def kafka_errors(module: Any) -> dict[str, list[str]]:
    """Validation messages and how every client failure is classified."""

    def fake(*polled: _KafkaMessage, **failures: Exception) -> _FakeKafka:
        kafka = _FakeKafka()
        kafka.polled = list(polled)
        kafka.failures.update(failures)
        return kafka

    message = _KafkaMessage("events", 0, 1, b"k", b"v")
    delivery = fake()
    delivery.delivery_error = "delivery failed"
    pending = fake()
    pending.pending = 1
    stale = module.BrokerMessage("events", 0, 1, b"k", b"v")
    consume = _one(lambda broker: broker.consume_one("events", "example-group"))

    def build(kafka: _FakeKafka, broker: Any) -> None:
        """Nothing beyond building the broker."""

    return {
        "empty bootstrap servers": _kafka_log(module, build, bootstrap_servers="  "),
        "missing confluent_kafka": _kafka_log(module, build, provided=None),
        "incomplete confluent_kafka": _kafka_log(
            module, build, provided=SimpleNamespace(Producer=dict, Consumer=dict)
        ),
        "producer construction fails": _kafka_log(
            module, build, fake(Producer=OSError("no brokers"))
        ),
        "empty topic": _kafka_log(module, _one(lambda broker: broker.publish(" ", b"payload"))),
        "text value": _kafka_log(module, _one(lambda broker: broker.publish("events", "value"))),
        "text key": _kafka_log(module, _one(lambda broker: broker.publish("events", b"v", "k"))),
        "produce fails": _kafka_log(
            module,
            _one(lambda broker: broker.publish("events", b"payload")),
            fake(produce=OSError("broker unavailable")),
        ),
        "delivery fails": _kafka_log(
            module, _one(lambda broker: broker.publish("events", b"x")), delivery
        ),
        "delivery times out": _kafka_log(
            module, _one(lambda broker: broker.publish("events", b"x")), pending
        ),
        "consume empty topic": _kafka_log(
            module, _one(lambda broker: broker.consume_one("", "example-group"))
        ),
        "consume empty group": _kafka_log(
            module, _one(lambda broker: broker.consume_one("events", " "))
        ),
        "consume zero timeout": _kafka_log(
            module, _one(lambda broker: broker.consume_one("events", "example-group", 0))
        ),
        "consumer construction fails": _kafka_log(
            module, consume, fake(Consumer=OSError("no group coordinator"))
        ),
        "poll fails": _kafka_log(module, consume, fake(poll=OSError("poll failed"))),
        "message error": _kafka_log(
            module, consume, fake(_KafkaMessage("events", 0, 1, b"k", b"v", "transport failure"))
        ),
        "null payload": _kafka_log(
            module, consume, fake(_KafkaMessage("events", 0, 1, b"k", None))
        ),
        "acknowledge without consumer": _kafka_log(
            module, _one(lambda broker: broker.acknowledge(stale))
        ),
        "acknowledge a non-message": _kafka_log(
            module,
            _after_consuming(lambda broker: broker.acknowledge(("events", 0, 1))),
            fake(message),
        ),
        "commit fails": _kafka_log(
            module,
            _after_consuming(lambda broker: broker.acknowledge(stale)),
            fake(message, commit=OSError("commit failed")),
        ),
        "consumer close fails": _kafka_log(
            module,
            _after_consuming(lambda broker: broker.close()),
            fake(message, close=OSError("close failed")),
        ),
        "flush and close fail": _kafka_log(
            module,
            _after_consuming(lambda broker: broker.close()),
            fake(message, flush=OSError("flush failed"), close=OSError("close failed")),
        ),
    }


KAFKA_SCENARIOS: dict[str, Callable[[Any], dict[str, list[str]]]] = {
    "publish": kafka_publish,
    "consume": kafka_consume,
    "errors": kafka_errors,
}


def produced_messages(module: Any) -> list[dict[str, Any]]:
    """The keyword arguments, but the delivery callback, of each produce call for PUBLISHED."""
    kafka = _FakeKafka()
    with _patched(module, kafka.importer(kafka)):
        broker = module.KafkaEventBroker(KAFKA_BOOTSTRAP)
    for args, kwargs in PUBLISHED:
        broker.publish(*args, **kwargs)
    produced = [call for call in kafka.calls if call[0] == "produce"]
    assert all(not args and callable(kwargs["callback"]) for _, args, kwargs in produced)
    return [{k: v for k, v in kwargs.items() if k != "callback"} for _, _, kwargs in produced]


# PostgreSQL: a recording stand-in for the psycopg module and its connection.

POSTGRES_DSN = "postgresql://example:example@localhost:5432/example"


class _FakePostgres(_Log):
    """``psycopg.connect`` and the connection and cursors it returns, in one log."""

    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        super().__init__()
        self.rows: list[tuple[Any, ...]] = rows or []

    def connect(self, *args: Any, **kwargs: Any) -> _FakePostgres:
        self.record("connect", *args, **kwargs)
        return self

    def execute(self, *args: Any, **kwargs: Any) -> _FakePostgres:
        self.record("execute", *args, **kwargs)
        return self

    def fetchone(self, *args: Any, **kwargs: Any) -> tuple[Any, ...] | None:
        self.record("fetchone", *args, **kwargs)
        return self.rows[0] if self.rows else None

    def fetchall(self, *args: Any, **kwargs: Any) -> list[tuple[Any, ...]]:
        self.record("fetchall", *args, **kwargs)
        return list(self.rows)

    def commit(self, *args: Any, **kwargs: Any) -> None:
        self.record("commit", *args, **kwargs)

    def rollback(self, *args: Any, **kwargs: Any) -> None:
        self.record("rollback", *args, **kwargs)

    def close(self, *args: Any, **kwargs: Any) -> None:
        self.record("close", *args, **kwargs)


RUNS: list[dict[str, Any]] = [
    {
        "pipeline_name": "demo",
        "run_id": "r1",
        "status": "success",
        "started_at": "2026-09-01T00:00:00+00:00",
        "ended_at": "2026-09-01T00:00:01+00:00",
        "duration_seconds": 1.0,
        "rows_read": 10,
        "rows_written": 9,
        "rows_rejected": 1,
        "files_processed": 1,
        "extra": {"source": "test"},
    },
    {"pipeline_name": "demo", "run_id": "r2", "status": "running", "started_at": ""},
    {
        "pipeline_name": "broker_to_iceberg",
        "run_id": "events:0:7",
        "status": "failed",
        "started_at": "2026-09-01T00:00:00Z",
        "ended_at": None,
        "duration_seconds": 0.30000000000000004,
        "files_rejected": 2,
        "warnings": ["late file", 'schema drift: "value"'],
        "errors": ["parse error at line 3"],
        "extra": {
            "attempt": 2,
            "nested": {"b": [1, 2.5, None], "a": True},
            "ratio": 0.1,
            "big": 100000000000000000000,
        },
    },
    {
        "pipeline_name": "donn\u00e9es",
        "run_id": "r-\u00e9",
        "status": "success",
        "started_at": "2026-09-01T00:00:00+01:00",
        "warnings": ["donn\u00e9es manquantes", "\u2603"],
        "errors": ["\u043a\u043b\u044e\u0447"],
        "extra": {"r\u00e9gion": "exemple", "emoji": "\U0001f600", "tab\tnew\nline": "</x>"},
    },
]
"""``RunMetadata`` keyword arguments saved by the ``save`` scenario."""

ROWS: list[tuple[Any, ...]] = [
    (
        "demo",
        "r1",
        "success",
        "2026-09-01T00:00:00+00:00",
        "2026-09-01T00:00:01+00:00",
        1.0,
        10,
        9,
        1,
        1,
        0,
        [],
        [],
        {"source": "test"},
    ),
    (
        "demo",
        "r2",
        "running",
        datetime(2026, 9, 1, 12, 30, tzinfo=UTC),
        None,
        Decimal("0"),
        0,
        0,
        0,
        0,
        0,
        '["w"]',
        "[]",
        '{"k": 1}',
    ),
    (
        "demo",
        "r3",
        "failed",
        None,
        datetime(2026, 9, 1, 0, 0, 1, 500000, tzinfo=timezone(timedelta(hours=1))),
        2,
        "3",
        4,
        5,
        6,
        7,
        ["a", "b"],
        ["e"],
        '{"nested": {"x": [1, 2]}}',
    ),
    ("demo", "r4", "success", date(2026, 9, 1), "", "0.5", True, 0, 0, 0, 0, "[]", "[]", "{}"),
]
"""Database rows (as psycopg may return them) read back by the ``read`` scenario."""

CLAIMS: list[tuple[str, str, list[tuple[Any, ...]]]] = [
    ("broker_to_iceberg", "events:0:7", [(True,)]),
    ("a:b", "c", [(True,)]),
    ("a", "b:c", [(False,)]),
    ("", "", []),
    ("donn\u00e9es", "r-1", [(None,)]),
]
"""(pipeline name, run id, rows the lock query returns) for the ``claims`` scenario."""


def _store(module: Any, postgres: _FakePostgres) -> Any:
    return module.PostgresRunStore(postgres)


def _postgres_log(
    module: Any, rows: list[tuple[Any, ...]] | None, act: Callable[..., Any], *args: Any
) -> list[str]:
    """Run ``act(store, *args)`` on a store over a fresh connection returning ``rows``."""
    postgres = _FakePostgres(rows)
    store = _store(module, postgres)
    postgres.step(lambda: act(store, *args))
    return postgres.log


def _claim(store: Any, pipeline_name: str, run_id: str) -> tuple[Any, Any]:
    return store.acquire_claim(pipeline_name, run_id), store.release_claim(pipeline_name, run_id)


def postgres_save(module: Any) -> dict[str, list[str]]:
    """The upsert statement, its parameters and the JSON column payloads of each run."""
    return {
        f"{arguments['pipeline_name']}/{arguments['run_id']}": _postgres_log(
            module, None, lambda store, run: store.save(run), module.RunMetadata(**arguments)
        )
        for arguments in RUNS
    }


def postgres_read(module: Any) -> dict[str, list[str]]:
    """The select statements and the snapshots built from each row shape."""

    def get(store: Any, pipeline_name: str, run_id: str) -> Any:
        return store.get(pipeline_name, run_id)

    def list_recent(store: Any, *limit: Any) -> Any:
        return store.list_recent(*limit)

    cases = {f"get {row[1]}": _postgres_log(module, [row], get, "demo", row[1]) for row in ROWS}
    cases["get missing"] = _postgres_log(module, None, get, "a", "b")
    for limit, rows in (((), list(ROWS)), ((5,), []), ((1,), ROWS[:1])):
        cases[f"list_recent{limit}"] = _postgres_log(module, rows, list_recent, *limit)
    for bad in (0, -1, True, "5", 2.0):
        cases[f"list_recent({bad!r})"] = _postgres_log(module, None, list_recent, bad)
    return cases


def postgres_claims(module: Any) -> dict[str, list[str]]:
    """The advisory-lock statements, their key and the transaction calls around them."""
    return {
        f"{name}/{run_id}": _postgres_log(module, rows, _claim, name, run_id)
        for name, run_id, rows in CLAIMS
    }


def postgres_connect(module: Any) -> dict[str, list[str]]:
    """How ``connect`` loads psycopg, passes the DSN on and classifies every failure."""

    def connect(provided: object | None, dsn: str = POSTGRES_DSN, close: bool = False) -> Any:
        log = provided if isinstance(provided, _FakePostgres) else _Log()

        def run() -> Any:
            store = module.PostgresRunStore.connect(dsn)
            if close:
                store.close()
            return store

        with _patched(module, log.importer(provided)):
            log.step(run)
        return log.log

    def failing(error: Exception) -> _FakePostgres:
        postgres = _FakePostgres()
        postgres.failures["connect"] = error
        return postgres

    return {
        "connect and close": connect(_FakePostgres(), close=True),
        "missing psycopg": connect(None),
        "psycopg without connect": connect(SimpleNamespace(connect=None)),
        "connection refused": connect(
            failing(OSError("connection refused")),
            "postgresql://example:secret@localhost:5432/example",
        ),
        "invalid DSN": connect(failing(ValueError("invalid DSN")), "not-a-dsn"),
        "wrong DSN type": connect(failing(TypeError("dsn must be a string"))),
    }


def postgres_failures(module: Any) -> dict[str, list[str]]:
    """Query and transaction failures, with the statement or run id they name."""
    metadata = module.RunMetadata(**RUNS[1])
    cases: dict[str, Callable[[Any], Any]] = {
        "save execute": lambda store: store.save(metadata),
        "save commit": lambda store: store.save(metadata),
        "get execute": lambda store: store.get("demo", "r2"),
        "get fetchone": lambda store: store.get("demo", "r2"),
        "list_recent fetchall": lambda store: store.list_recent(),
        "acquire_claim fetchone": lambda store: store.acquire_claim("demo", "r2"),
        "acquire_claim commit": lambda store: store.acquire_claim("demo", "r2"),
        "release_claim rollback": lambda store: store.release_claim("demo", "r2"),
        "release_claim execute": lambda store: store.release_claim("demo", "r2"),
        "release_claim commit": lambda store: store.release_claim("demo", "r2"),
    }
    logs: dict[str, list[str]] = {}
    for label, act in cases.items():
        postgres = _FakePostgres([(True,)])
        failing = label.split()[-1]
        postgres.failures[failing] = OSError(f"{failing} failed")
        postgres.step(partial(act, _store(module, postgres)))
        logs[label] = postgres.log
    return logs


POSTGRES_SCENARIOS: dict[str, Callable[[Any], dict[str, list[str]]]] = {
    "save": postgres_save,
    "read": postgres_read,
    "claims": postgres_claims,
    "connect": postgres_connect,
    "failures": postgres_failures,
}


def run_metadata_statements(module: Any) -> dict[str, str]:
    """The statement each store method sends, by method."""
    acts: dict[str, Callable[[Any], Any]] = {
        "save": lambda store: store.save(module.RunMetadata(**RUNS[0])),
        "get": lambda store: store.get("demo", "r1"),
        "list_recent": lambda store: store.list_recent(),
        "acquire_claim": lambda store: store.acquire_claim("demo", "r1"),
        "release_claim": lambda store: store.release_claim("demo", "r1"),
    }
    statements: dict[str, str] = {}
    for name, act in acts.items():
        postgres = _FakePostgres()
        act(_store(module, postgres))
        [query] = [args[0] for call, args, _ in postgres.calls if call == "execute"]
        statements[name] = query
    return statements


def json_columns(module: Any) -> list[tuple[Any, ...]]:
    """The warnings, errors and extra parameters ``save`` sends for each run in RUNS."""
    columns = []
    for arguments in RUNS:
        postgres = _FakePostgres()
        _store(module, postgres).save(module.RunMetadata(**arguments))
        [parameters] = [args[1] for call, args, _ in postgres.calls if call == "execute"]
        columns.append(parameters[11:])
    return columns


def claim_keys(module: Any) -> list[list[Any]]:
    """The parameters of the lock and unlock statements for each claim in CLAIMS."""
    keys = []
    for pipeline_name, run_id, rows in CLAIMS:
        postgres = _FakePostgres(rows)
        _claim(_store(module, postgres), pipeline_name, run_id)
        keys.append([args[1] for call, args, _ in postgres.calls if call == "execute"])
    return keys


# The statements PostgresRunStore sends, byte for byte.
SAVE_SQL = (
    "\n"
    "        INSERT INTO pipeline_runs (\n"
    "            pipeline_name, run_id, status, started_at, ended_at, duration_seconds,\n"
    "            rows_read, rows_written, rows_rejected, files_processed, files_rejected,\n"
    "            warnings, errors, extra\n"
    "        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb,%s::jsonb)\n"
    "        ON CONFLICT (pipeline_name, run_id) DO UPDATE SET\n"
    "            status=EXCLUDED.status,\n"
    "            started_at=EXCLUDED.started_at,\n"
    "            ended_at=EXCLUDED.ended_at,\n"
    "            duration_seconds=EXCLUDED.duration_seconds,\n"
    "            rows_read=EXCLUDED.rows_read,\n"
    "            rows_written=EXCLUDED.rows_written,\n"
    "            rows_rejected=EXCLUDED.rows_rejected,\n"
    "            files_processed=EXCLUDED.files_processed,\n"
    "            files_rejected=EXCLUDED.files_rejected,\n"
    "            warnings=EXCLUDED.warnings,\n"
    "            errors=EXCLUDED.errors,\n"
    "            extra=EXCLUDED.extra,\n"
    "            updated_at=now()\n"
    "        "
)
GET_SQL = (
    "SELECT pipeline_name, run_id, status, started_at, ended_at, duration_seconds, rows_read, "
    "rows_written, rows_rejected, files_processed, files_rejected, warnings, errors, extra "
    "FROM pipeline_runs WHERE pipeline_name=%s AND run_id=%s"
)
LIST_RECENT_SQL = (
    "SELECT pipeline_name, run_id, status, started_at, ended_at, duration_seconds, rows_read, "
    "rows_written, rows_rejected, files_processed, files_rejected, warnings, errors, extra "
    "FROM pipeline_runs ORDER BY started_at DESC NULLS LAST, recorded_at DESC LIMIT %s"
)
ADVISORY_LOCK_SQL = "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))"
ADVISORY_UNLOCK_SQL = "SELECT pg_advisory_unlock(hashtextextended(%s, 0))"

# The warnings, errors and extra parameters of each run in RUNS: json.dumps with its defaults
# (ASCII escapes, insertion order), cast to jsonb by SAVE_SQL.
JSON_COLUMNS: list[tuple[str, str, str]] = [
    ("[]", "[]", '{"source": "test"}'),
    ("[]", "[]", "{}"),
    (
        '["late file", "schema drift: \\"value\\""]',
        '["parse error at line 3"]',
        (
            '{"attempt": 2, "nested": {"b": [1, 2.5, null], "a": true}, '
            '"ratio": 0.1, "big": 100000000000000000000}'
        ),
    ),
    (
        '["donn\\u00e9es manquantes", "\\u2603"]',
        '["\\u043a\\u043b\\u044e\\u0447"]',
        ('{"r\\u00e9gion": "exemple", "emoji": "\\ud83d\\ude00", "tab\\tnew\\nline": "</x>"}'),
    ),
]

# The advisory-lock key of each claim in CLAIMS, the one parameter of both ADVISORY_LOCK_SQL and
# ADVISORY_UNLOCK_SQL: f"{len(pipeline_name)}:{pipeline_name}{len(run_id)}:{run_id}".
CLAIM_KEYS: list[str] = [
    "17:broker_to_iceberg10:events:0:7",
    "3:a:b1:c",
    "1:a3:b:c",
    "0:0:",
    "7:donn\xe9es3:r-1",
]

# The keyword arguments of each produce() call for PUBLISHED, but the delivery callback: no
# headers, partition or timestamp, and the topic, key and value exactly as given.
PRODUCED: list[dict[str, Any]] = [
    {"topic": "events", "value": b"payload", "key": None},
    {"topic": "events", "value": b"payload", "key": b"key"},
    {"topic": "events", "value": b"payload", "key": b"positional-key"},
    {"topic": " padded ", "value": b"", "key": None},
    {"topic": "sensor-events", "value": b'{"event_id":"e-1","value":1.5}', "key": b"e-1"},
    {"topic": "events", "value": b"\x00\x7f\x80\xff", "key": b""},
]

# The log of each case, by scenario.
KAFKA_FROZEN: dict[str, dict[str, list[str]]] = {
    "publish": {
        "publish": [
            "import_module('confluent_kafka')",
            "Producer({'bootstrap.servers': 'localhost:9092'})",
            "returned <KafkaEventBroker>",
            "produce(topic='events', value=b'payload', key=None, callback=<callable>)",
            "flush(10.0)",
            "returned None",
            "produce(topic='events', value=b'payload', key=b'key', callback=<callable>)",
            "flush(10.0)",
            "returned None",
            (
                "produce(topic='events', value=b'payload', key=b'positional-key', "
                "callback=<callable>)"
            ),
            "flush(10.0)",
            "returned None",
            "produce(topic=' padded ', value=b'', key=None, callback=<callable>)",
            "flush(10.0)",
            "returned None",
            (
                "produce(topic='sensor-events', "
                'value=b\'{"event_id":"e-1","value":1.5}\', key=b\'e-1\', '
                "callback=<callable>)"
            ),
            "flush(10.0)",
            "returned None",
            "produce(topic='events', value=b'\\x00\\x7f\\x80\\xff', key=b'', callback=<callable>)",
            "flush(10.0)",
            "returned None",
            "flush(10.0)",
            "returned None",
        ]
    },
    "consume": {
        "consume": [
            "import_module('confluent_kafka')",
            "Producer({'bootstrap.servers': 'localhost:9092'})",
            "returned <KafkaEventBroker>",
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(10.0)",
            "returned BrokerMessage(topic='events', partition=3, offset=41, key=b'k', value=b'v')",
            "TopicPartition('events', 3, 42)",
            "commit(offsets=[TopicPartition('events', 3, 42)], asynchronous=False)",
            "returned None",
            "close()",
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(2.5)",
            "returned None",
            "close()",
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'another-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['other-events'])",
            "poll(0.5)",
            (
                "returned BrokerMessage(topic='other-events', partition=0, offset=0, "
                "key=None, value=b'from-bytearray')"
            ),
            "TopicPartition('other-events', 0, 1)",
            "commit(offsets=[TopicPartition('other-events', 0, 1)], asynchronous=False)",
            "returned None",
            "flush(10.0)",
            "close()",
            "returned None",
            "raised RuntimeError: cannot acknowledge without an active Kafka consumer",
        ]
    },
    "errors": {
        "empty bootstrap servers": ["raised ValueError: bootstrap_servers must not be empty"],
        "missing confluent_kafka": [
            "import_module('confluent_kafka')",
            (
                "raised DependencyError: confluent-kafka is required for Kafka broker "
                "support (from ModuleNotFoundError)"
            ),
        ],
        "incomplete confluent_kafka": [
            "import_module('confluent_kafka')",
            (
                "raised DependencyError: confluent-kafka does not expose Producer, "
                "Consumer, and TopicPartition"
            ),
        ],
        "producer construction fails": [
            "import_module('confluent_kafka')",
            "Producer({'bootstrap.servers': 'localhost:9092'})",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "no brokers (from OSError)"
            ),
        ],
        "empty topic": ["raised ValueError: topic must not be empty"],
        "text value": ["raised TypeError: value must be bytes"],
        "text key": ["raised TypeError: key must be bytes or None"],
        "produce fails": [
            "produce(topic='events', value=b'payload', key=None, callback=<callable>)",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "broker unavailable (from OSError)"
            ),
        ],
        "delivery fails": [
            "produce(topic='events', value=b'x', key=None, callback=<callable>)",
            "flush(10.0)",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "delivery failed (from RuntimeError)"
            ),
        ],
        "delivery times out": [
            "produce(topic='events', value=b'x', key=None, callback=<callable>)",
            "flush(10.0)",
            "raised OperationTimeoutError: Operation 'Kafka publish' timed out after 10.0 seconds",
        ],
        "consume empty topic": ["raised ValueError: topic must not be empty"],
        "consume empty group": ["raised ValueError: group_id must not be empty"],
        "consume zero timeout": ["raised ValueError: timeout_seconds must be positive"],
        "consumer construction fails": [
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "no group coordinator (from OSError)"
            ),
        ],
        "poll fails": [
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(10.0)",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "poll failed (from OSError)"
            ),
        ],
        "message error": [
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(10.0)",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "transport failure (from RuntimeError)"
            ),
        ],
        "null payload": [
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(10.0)",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "Kafka message payload is unexpectedly null (from RuntimeError)"
            ),
        ],
        "acknowledge without consumer": [
            "raised RuntimeError: cannot acknowledge without an active Kafka consumer"
        ],
        "acknowledge a non-message": [
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(10.0)",
            "returned BrokerMessage(topic='events', partition=0, offset=1, key=b'k', value=b'v')",
            "raised TypeError: message must be a BrokerMessage",
        ],
        "commit fails": [
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(10.0)",
            "returned BrokerMessage(topic='events', partition=0, offset=1, key=b'k', value=b'v')",
            "TopicPartition('events', 0, 2)",
            "commit(offsets=[TopicPartition('events', 0, 2)], asynchronous=False)",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "commit failed (from OSError)"
            ),
        ],
        "consumer close fails": [
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(10.0)",
            "returned BrokerMessage(topic='events', partition=0, offset=1, key=b'k', value=b'v')",
            "flush(10.0)",
            "close()",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "close failed (from OSError)"
            ),
        ],
        "flush and close fail": [
            (
                "Consumer({'bootstrap.servers': 'localhost:9092', 'group.id': "
                "'example-group', 'auto.offset.reset': 'earliest', "
                "'enable.auto.commit': False})"
            ),
            "subscribe(['events'])",
            "poll(10.0)",
            "returned BrokerMessage(topic='events', partition=0, offset=1, key=b'k', value=b'v')",
            "flush(10.0)",
            "close()",
            (
                "raised ServiceConnectionError: Failed to connect to service 'Kafka': "
                "flush failed (from OSError)"
            ),
        ],
    },
}

RUN_METADATA_FROZEN: dict[str, dict[str, list[str]]] = {
    "save": {
        "demo/r1": [
            (
                f"execute({SAVE_SQL!r}, ('demo', 'r1', 'success', "
                "'2026-09-01T00:00:00+00:00', '2026-09-01T00:00:01+00:00', 1.0, 10, 9, "
                "1, 1, 0, '[]', '[]', '{\"source\": \"test\"}'))"
            ),
            "commit()",
            "returned None",
        ],
        "demo/r2": [
            (
                f"execute({SAVE_SQL!r}, ('demo', 'r2', 'running', None, None, 0.0, 0, "
                "0, 0, 0, 0, '[]', '[]', '{}'))"
            ),
            "commit()",
            "returned None",
        ],
        "broker_to_iceberg/events:0:7": [
            (
                f"execute({SAVE_SQL!r}, ('broker_to_iceberg', 'events:0:7', 'failed', "
                "'2026-09-01T00:00:00Z', None, 0.30000000000000004, 0, 0, 0, 0, 2, "
                '\'["late file", "schema drift: \\\\"value\\\\""]\', \'["parse '
                'error at line 3"]\', \'{"attempt": 2, "nested": {"b": [1, 2.5, '
                'null], "a": true}, "ratio": 0.1, "big": '
                "100000000000000000000}'))"
            ),
            "commit()",
            "returned None",
        ],
        "donn\xe9es/r-\xe9": [
            (
                f"execute({SAVE_SQL!r}, ('donn\xe9es', 'r-\xe9', 'success', "
                "'2026-09-01T00:00:00+01:00', None, 0.0, 0, 0, 0, 0, 0, "
                '\'["donn\\\\u00e9es manquantes", "\\\\u2603"]\', '
                '\'["\\\\u043a\\\\u043b\\\\u044e\\\\u0447"]\', \'{"r\\\\u00e9gion": '
                '"exemple", "emoji": "\\\\ud83d\\\\ude00", '
                '"tab\\\\tnew\\\\nline": "</x>"}\'))'
            ),
            "commit()",
            "returned None",
        ],
    },
    "read": {
        "get r1": [
            f"execute({GET_SQL!r}, ('demo', 'r1'))",
            "fetchone()",
            (
                "returned RunMetadata(pipeline_name='demo', run_id='r1', "
                "status='success', started_at='2026-09-01T00:00:00+00:00', "
                "ended_at='2026-09-01T00:00:01+00:00', duration_seconds=1.0, "
                "rows_read=10, rows_written=9, rows_rejected=1, files_processed=1, "
                "files_rejected=0, warnings=[], errors=[], extra={'source': 'test'})"
            ),
        ],
        "get r2": [
            f"execute({GET_SQL!r}, ('demo', 'r2'))",
            "fetchone()",
            (
                "returned RunMetadata(pipeline_name='demo', run_id='r2', "
                "status='running', started_at='2026-09-01T12:30:00+00:00', "
                "ended_at=None, duration_seconds=0.0, rows_read=0, rows_written=0, "
                "rows_rejected=0, files_processed=0, files_rejected=0, warnings=['w'], "
                "errors=[], extra={'k': 1})"
            ),
        ],
        "get r3": [
            f"execute({GET_SQL!r}, ('demo', 'r3'))",
            "fetchone()",
            (
                "returned RunMetadata(pipeline_name='demo', run_id='r3', "
                "status='failed', started_at='', "
                "ended_at='2026-09-01T00:00:01.500000+01:00', duration_seconds=2.0, "
                "rows_read=3, rows_written=4, rows_rejected=5, files_processed=6, "
                "files_rejected=7, warnings=['a', 'b'], errors=['e'], extra={'nested': "
                "{'x': [1, 2]}})"
            ),
        ],
        "get r4": [
            f"execute({GET_SQL!r}, ('demo', 'r4'))",
            "fetchone()",
            (
                "returned RunMetadata(pipeline_name='demo', run_id='r4', "
                "status='success', started_at='2026-09-01', ended_at=None, "
                "duration_seconds=0.5, rows_read=1, rows_written=0, rows_rejected=0, "
                "files_processed=0, files_rejected=0, warnings=[], errors=[], extra={})"
            ),
        ],
        "get missing": [f"execute({GET_SQL!r}, ('a', 'b'))", "fetchone()", "returned None"],
        "list_recent()": [
            f"execute({LIST_RECENT_SQL!r}, (20,))",
            "fetchall()",
            (
                "returned [RunMetadata(pipeline_name='demo', run_id='r1', "
                "status='success', started_at='2026-09-01T00:00:00+00:00', "
                "ended_at='2026-09-01T00:00:01+00:00', duration_seconds=1.0, "
                "rows_read=10, rows_written=9, rows_rejected=1, files_processed=1, "
                "files_rejected=0, warnings=[], errors=[], extra={'source': 'test'}), "
                "RunMetadata(pipeline_name='demo', run_id='r2', status='running', "
                "started_at='2026-09-01T12:30:00+00:00', ended_at=None, "
                "duration_seconds=0.0, rows_read=0, rows_written=0, rows_rejected=0, "
                "files_processed=0, files_rejected=0, warnings=['w'], errors=[], "
                "extra={'k': 1}), RunMetadata(pipeline_name='demo', run_id='r3', "
                "status='failed', started_at='', "
                "ended_at='2026-09-01T00:00:01.500000+01:00', duration_seconds=2.0, "
                "rows_read=3, rows_written=4, rows_rejected=5, files_processed=6, "
                "files_rejected=7, warnings=['a', 'b'], errors=['e'], extra={'nested': "
                "{'x': [1, 2]}}), RunMetadata(pipeline_name='demo', run_id='r4', "
                "status='success', started_at='2026-09-01', ended_at=None, "
                "duration_seconds=0.5, rows_read=1, rows_written=0, rows_rejected=0, "
                "files_processed=0, files_rejected=0, warnings=[], errors=[], "
                "extra={})]"
            ),
        ],
        "list_recent(5,)": [f"execute({LIST_RECENT_SQL!r}, (5,))", "fetchall()", "returned []"],
        "list_recent(1,)": [
            f"execute({LIST_RECENT_SQL!r}, (1,))",
            "fetchall()",
            (
                "returned [RunMetadata(pipeline_name='demo', run_id='r1', "
                "status='success', started_at='2026-09-01T00:00:00+00:00', "
                "ended_at='2026-09-01T00:00:01+00:00', duration_seconds=1.0, "
                "rows_read=10, rows_written=9, rows_rejected=1, files_processed=1, "
                "files_rejected=0, warnings=[], errors=[], extra={'source': 'test'})]"
            ),
        ],
        "list_recent(0)": ["raised ValueError: limit must be positive"],
        "list_recent(-1)": ["raised ValueError: limit must be positive"],
        "list_recent(True)": ["raised TypeError: limit must be an integer"],
        "list_recent('5')": ["raised TypeError: limit must be an integer"],
        "list_recent(2.0)": ["raised TypeError: limit must be an integer"],
    },
    "claims": {
        "broker_to_iceberg/events:0:7": [
            f"execute({ADVISORY_LOCK_SQL!r}, ('17:broker_to_iceberg10:events:0:7',))",
            "fetchone()",
            "commit()",
            "rollback()",
            f"execute({ADVISORY_UNLOCK_SQL!r}, ('17:broker_to_iceberg10:events:0:7',))",
            "commit()",
            "returned (True, None)",
        ],
        "a:b/c": [
            f"execute({ADVISORY_LOCK_SQL!r}, ('3:a:b1:c',))",
            "fetchone()",
            "commit()",
            "rollback()",
            f"execute({ADVISORY_UNLOCK_SQL!r}, ('3:a:b1:c',))",
            "commit()",
            "returned (True, None)",
        ],
        "a/b:c": [
            f"execute({ADVISORY_LOCK_SQL!r}, ('1:a3:b:c',))",
            "fetchone()",
            "commit()",
            "rollback()",
            f"execute({ADVISORY_UNLOCK_SQL!r}, ('1:a3:b:c',))",
            "commit()",
            "returned (False, None)",
        ],
        "/": [
            f"execute({ADVISORY_LOCK_SQL!r}, ('0:0:',))",
            "fetchone()",
            "commit()",
            "rollback()",
            f"execute({ADVISORY_UNLOCK_SQL!r}, ('0:0:',))",
            "commit()",
            "returned (False, None)",
        ],
        "donn\xe9es/r-1": [
            f"execute({ADVISORY_LOCK_SQL!r}, ('7:donn\xe9es3:r-1',))",
            "fetchone()",
            "commit()",
            "rollback()",
            f"execute({ADVISORY_UNLOCK_SQL!r}, ('7:donn\xe9es3:r-1',))",
            "commit()",
            "returned (False, None)",
        ],
    },
    "connect": {
        "connect and close": [
            "import_module('psycopg')",
            "connect('postgresql://example:example@localhost:5432/example')",
            "close()",
            "returned <PostgresRunStore>",
        ],
        "missing psycopg": [
            "import_module('psycopg')",
            (
                "raised DependencyError: psycopg is required for PostgreSQL metadata "
                "storage (from ModuleNotFoundError)"
            ),
        ],
        "psycopg without connect": [
            "import_module('psycopg')",
            "raised DependencyError: psycopg installation does not expose connect()",
        ],
        "connection refused": [
            "import_module('psycopg')",
            "connect('postgresql://example:secret@localhost:5432/example')",
            (
                "raised DatabaseConnectionError: PostgreSQL connection failed: "
                "connection refused (from OSError)"
            ),
        ],
        "invalid DSN": [
            "import_module('psycopg')",
            "connect('not-a-dsn')",
            "raised ValueError: invalid DSN",
        ],
        "wrong DSN type": [
            "import_module('psycopg')",
            "connect('postgresql://example:example@localhost:5432/example')",
            "raised TypeError: dsn must be a string",
        ],
    },
    "failures": {
        "save execute": [
            (
                f"execute({SAVE_SQL!r}, ('demo', 'r2', 'running', None, None, 0.0, 0, "
                "0, 0, 0, 0, '[]', '[]', '{}'))"
            ),
            (
                f"raised QueryExecutionError: Query failed: {SAVE_SQL} (execute failed) "
                "(from OSError)"
            ),
        ],
        "save commit": [
            (
                f"execute({SAVE_SQL!r}, ('demo', 'r2', 'running', None, None, 0.0, 0, "
                "0, 0, 0, 0, '[]', '[]', '{}'))"
            ),
            "commit()",
            "raised TransactionError: Database commit failed: commit failed (from OSError)",
        ],
        "get execute": [
            f"execute({GET_SQL!r}, ('demo', 'r2'))",
            f"raised QueryExecutionError: Query failed: {GET_SQL} (execute failed) (from OSError)",
        ],
        "get fetchone": [
            f"execute({GET_SQL!r}, ('demo', 'r2'))",
            "fetchone()",
            (
                f"raised QueryExecutionError: Query failed: {GET_SQL} (fetchone failed) "
                "(from OSError)"
            ),
        ],
        "list_recent fetchall": [
            f"execute({LIST_RECENT_SQL!r}, (20,))",
            "fetchall()",
            (
                f"raised QueryExecutionError: Query failed: {LIST_RECENT_SQL} (fetchall "
                "failed) (from OSError)"
            ),
        ],
        "acquire_claim fetchone": [
            f"execute({ADVISORY_LOCK_SQL!r}, ('4:demo2:r2',))",
            "fetchone()",
            (
                f"raised QueryExecutionError: Query failed: {ADVISORY_LOCK_SQL} "
                "(fetchone failed) (from OSError)"
            ),
        ],
        "acquire_claim commit": [
            f"execute({ADVISORY_LOCK_SQL!r}, ('4:demo2:r2',))",
            "fetchone()",
            "commit()",
            "raised TransactionError: Database commit failed: commit failed (from OSError)",
        ],
        "release_claim rollback": [
            "rollback()",
            "raised TransactionError: Database rollback failed: rollback failed (from OSError)",
        ],
        "release_claim execute": [
            "rollback()",
            f"execute({ADVISORY_UNLOCK_SQL!r}, ('4:demo2:r2',))",
            (
                f"raised QueryExecutionError: Query failed: {ADVISORY_UNLOCK_SQL} "
                "(execute failed) (from OSError)"
            ),
        ],
        "release_claim commit": [
            "rollback()",
            f"execute({ADVISORY_UNLOCK_SQL!r}, ('4:demo2:r2',))",
            "commit()",
            "raised TransactionError: Database commit failed: commit failed (from OSError)",
        ],
    },
}

KAFKA_CASES = [(scenario, case) for scenario, cases in KAFKA_FROZEN.items() for case in cases]
RUN_METADATA_CASES = [
    (scenario, case) for scenario, cases in RUN_METADATA_FROZEN.items() for case in cases
]


@pytest.mark.parametrize(("scenario", "case"), KAFKA_CASES)
def test_kafka_calls_and_outcomes_are_frozen(scenario: str, case: str) -> None:
    assert KAFKA_SCENARIOS[scenario](streaming_kafka)[case] == KAFKA_FROZEN[scenario][case]


@pytest.mark.parametrize(("scenario", "case"), RUN_METADATA_CASES)
def test_run_metadata_calls_and_outcomes_are_frozen(scenario: str, case: str) -> None:
    observed = POSTGRES_SCENARIOS[scenario](run_metadata)[case]
    assert observed == RUN_METADATA_FROZEN[scenario][case]


def test_every_kafka_and_run_metadata_case_is_frozen() -> None:
    assert {name: set(run(streaming_kafka)) for name, run in KAFKA_SCENARIOS.items()} == {
        name: set(cases) for name, cases in KAFKA_FROZEN.items()
    }
    assert {name: set(run(run_metadata)) for name, run in POSTGRES_SCENARIOS.items()} == {
        name: set(cases) for name, cases in RUN_METADATA_FROZEN.items()
    }


def test_kafka_produced_messages_are_frozen() -> None:
    assert produced_messages(streaming_kafka) == PRODUCED


def test_run_metadata_statements_are_frozen() -> None:
    assert run_metadata_statements(run_metadata) == {
        "save": SAVE_SQL,
        "get": GET_SQL,
        "list_recent": LIST_RECENT_SQL,
        "acquire_claim": ADVISORY_LOCK_SQL,
        "release_claim": ADVISORY_UNLOCK_SQL,
    }


def test_run_metadata_json_columns_are_frozen() -> None:
    assert json_columns(run_metadata) == JSON_COLUMNS


def test_advisory_lock_keys_are_frozen() -> None:
    assert claim_keys(run_metadata) == [[(key,), (key,)] for key in CLAIM_KEYS]


# Provider registry.
#
# The scenarios below read a provider registry the way the lab does: the provider report that
# ``config providers`` prints, each ``config providers --capability`` listing, lookups by ID, and
# every assessment or error of ``config quota``. The same code was run against the lab's
# config/providers.py at SOURCE_COMMIT in two ways, and its output is frozen below:
#
# * ``registry_reports`` with the lab's PROVIDERS replaced by ``example_providers``, obviously
#   fictional providers of every shape, gave EXAMPLE_REGISTRY_REPORTS. The same providers,
#   registered here through install_providers, must give the same bytes.
# * ``documented_reports`` over the lab's own registry gave LAB_REGISTRY_DOCUMENTED: the public
#   vendor facts of its providers with quotas, and every assessment (as a SHA-256 when it
#   succeeds). The documented profiles, registered here, must give the same bytes. The rest of the
#   lab's provider report describes its deployment, so it is not frozen in this repository.


def example_providers(model: Any) -> dict[str, Any]:
    """Obviously fictional providers, in registration order, one of each shape a report shows.

    ``model`` defines ``Provider``, ``Quota`` and the enums: the lab's ``config/providers.py`` at
    ``SOURCE_COMMIT``, or ``data_platform_core.config.providers`` here.
    """
    pricing = "https://example.invalid/pricing"
    limits = "https://example.invalid/limits"
    capability, evidence, status = model.Capability, model.Evidence, model.ProviderStatus
    quota = model.Quota
    entries = (
        model.Provider(
            provider_id="example-object-store",
            supplier="Example Cloud",
            service="Example object storage (S3-compatible API)",
            plan="Example free tier",
            env_file=".env.example",
            capabilities={capability.OBJECT_STORAGE: evidence.VERIFIED},
            quotas=(
                quota(
                    "storage",
                    10 * model.GB,
                    "bytes",
                    "month-average",
                    "account",
                    pricing,
                    "Example storage note.",
                ),
                quota("class-a-operations", 1_000_000, "operations", "month", "account", pricing),
                quota("egress", 0.5 * model.GB, "bytes", "rolling-7-days", "account", limits, ""),
            ),
            spending_guard="Example guard: usage beyond the free tier is refused.",
            docs="docs/example-object-store.md",
            category="object-storage",
            engine="example-s3",
            auth="Example access keys, one pair per role",
            credential_references=("EXAMPLE_ACCESS_KEY_ID", "EXAMPLE_SECRET_ACCESS_KEY"),
        ),
        model.Provider(
            provider_id="example-sql",
            supplier="Example Databases",
            service="Example serverless SQL (database example_db)",
            plan="Example plan with a $0 limit",
            env_file=".env.example-sql",
            capabilities={
                capability.RELATIONAL_SQL: evidence.VERIFIED,
                capability.TRANSACTIONS: evidence.VERIFIED,
                capability.JSON_DOCUMENTS: evidence.DOCUMENTED,
                capability.FULL_TEXT_SEARCH: evidence.DOCUMENTED,
                capability.VECTOR_INDEX: evidence.DOCUMENTED,
                capability.VECTOR_STORAGE: evidence.UNKNOWN,
                capability.DOCUMENT_STORE: evidence.UNSUPPORTED,
            },
            quotas=(
                quota(
                    "storage",
                    5 * model.GIB,
                    "bytes",
                    "instant",
                    "project",
                    limits,
                    "Writes fail when it is exceeded.",
                ),
                quota("compute", 100, "cu-hours", "month", "project", pricing),
                quota("connections", 400, "connections", "instant", "instance", limits),
            ),
            spending_guard="Example guard: the monthly limit stays at $0.",
            docs="docs/example-sql.md",
            category="relational",
            engine="example-sql",
            status=status.UNVERIFIED,
            auth="Example reader and writer users",
            credential_references=("EXAMPLE_READER_USER", "EXAMPLE_READER_PASSWORD"),
        ),
        model.Provider(
            provider_id="example-local",
            supplier="Example Software",
            service="Example local document store",
            plan="Self-hosted",
            env_file=None,
            capabilities={capability.DOCUMENT_STORE: evidence.DOCUMENTED},
            quotas=(),
            spending_guard="Runs locally.",
            docs="docs/example-local.md",
            category="document",
            engine="example-documents",
            status=status.LOCAL,
            auth="Example loopback connection",
        ),
        model.Provider(
            provider_id="example-inactive-broker",
            supplier="Example Cloud",
            service="Example broker (not provisioned)",
            plan="Not provisioned",
            env_file=".env.example",
            capabilities={
                capability.EVENT_BROKER: evidence.DOCUMENTED,
                capability.OBJECT_STORAGE: evidence.DOCUMENTED,
            },
            quotas=(quota("messages", 10_000_000, "messages", "month", "project", pricing),),
            spending_guard="Inactive.",
            docs="docs/example-broker.md",
            category="event-broker",
            engine="example-broker",
            status=status.INACTIVE,
        ),
        model.Provider(
            provider_id="another-example-documents",
            supplier="Another Example",
            service="Another example document database",
            plan="Free",
            env_file=".env.another-example",
            capabilities={
                capability.DOCUMENT_STORE: evidence.VERIFIED,
                capability.JSON_DOCUMENTS: evidence.VERIFIED,
                capability.CHANGE_STREAMS: evidence.DOCUMENTED,
                capability.FULL_TEXT_SEARCH: evidence.DOCUMENTED,
                capability.TRANSACTIONS: evidence.DOCUMENTED,
                capability.RELATIONAL_SQL: evidence.UNSUPPORTED,
            },
            quotas=(
                quota(
                    "storage",
                    1 * model.GIB,
                    "bytes",
                    "instant",
                    "database",
                    pricing,
                    "Documents plus index entries.",
                ),
                quota("document-reads", 50_000, "operations", "day-pacific", "project", pricing),
            ),
            spending_guard="Example guard: no billing account.",
            docs="docs/another-example.md",
            category="document",
            engine="example-documents",
            status=status.OPERATIONAL,
            auth="Example database user",
            credential_references=("ANOTHER_EXAMPLE_USERNAME",),
        ),
    )
    return {item.provider_id: item for item in entries}


def provider_outcome(function: Callable[..., Any], *args: Any) -> list[Any]:
    """``["ok", result]``, or ``["error", type name, message]`` as the lab's commands print it."""
    try:
        return ["ok", function(*args)]
    except Exception as error:
        return ["error", type(error).__name__, str(error)]


def quota_measurements(model: Any, lookup: Any) -> dict[str, list[Any]]:
    """Named sets of measurements of the registered quotas, valid and invalid."""
    ratios = (0, 0.5, 0.6999, 0.7, 0.8499, 0.85, 0.9499, 0.95, 1.2, None)
    bases = tuple(model.Basis)
    pairs = [(item, quota) for item in lookup.PROVIDERS.values() for quota in item.quotas]
    sweep: list[Any] = []
    for index, (item, quota) in enumerate(pairs):
        ratio = ratios[index % len(ratios)]
        sweep.append(
            model.Measurement(
                item.provider_id,
                quota.metric,
                None if ratio is None else quota.limit * ratio,
                quota.unit,
                f"example-method-{index}",
                "2026-12-06T00:00:00Z" if index % 2 else None,
                bases[index % len(bases)],
            )
        )
    first, quota = pairs[0]

    def one(**changes: Any) -> Any:
        fields = {
            "provider_id": first.provider_id,
            "metric": quota.metric,
            "value": quota.limit / 2,
            "unit": quota.unit,
            "method": "example",
        }
        return model.Measurement(**{**fields, **changes})

    return {
        "none": [],
        "sweep": sweep,
        "unknown-provider": [one(provider_id="nowhere")],
        "unknown-provider-and-metric": [one(provider_id="nowhere", metric="nothing")],
        "unknown-metric": [one(metric="nothing")],
        "wrong-unit": [one(unit="gigabytes")],
        "wrong-unit-and-negative": [one(unit="gigabytes", value=-1.0)],
        "negative": [one(value=-1.0)],
        "duplicate": [one(), one(value=1.0)],
        "duplicate-not-measured": [one(value=None), one(value=None)],
        "valid-then-invalid": [*sweep[:2], one(metric="nothing")],
    }


def assessment_reports(model: Any, lookup: Any) -> dict[str, list[Any]]:
    """What ``config quota`` prints for each set of measurements, or the error it reports."""
    return {
        name: provider_outcome(
            lambda items: [item.describe() for item in lookup.assess(items)], measurements
        )
        for name, measurements in quota_measurements(model, lookup).items()
    }


def registry_reports(model: Any, lookup: Any) -> dict[str, Any]:
    """Everything the lab reads from its registry, for the providers registered in ``lookup``.

    ``config providers`` prints ``providers``, and ``config providers --capability`` each entry
    of ``capabilities``; the probes look providers up by ID.
    """
    return {
        "providers": [item.describe() for item in lookup.PROVIDERS.values()],
        "capabilities": {
            capability.value: [
                {"provider": name, "evidence": evidence.value}
                for name, evidence in lookup.providers_for(capability)
            ]
            for capability in model.Capability
        },
        "lookups": [
            provider_outcome(lambda name: lookup.provider(name) is lookup.PROVIDERS[name], name)
            for name in [*lookup.PROVIDERS, "nowhere", "", "EXAMPLE-SQL"]
        ],
        "assessments": assessment_reports(model, lookup),
    }


PUBLIC_FIELDS = ("provider", "supplier", "capabilities", "quotas", "category", "engine")
"""The fields of a provider report that hold only public vendor facts."""


def assessment_digest(outcome: list[Any]) -> list[Any]:
    """An ``ok`` outcome as its number of assessments and the SHA-256 of their JSON; an error as is.

    The JSON keeps the key order, so the digest covers it as well as every value.
    """
    if outcome[0] != "ok":
        return outcome
    text = json.dumps(outcome[1])
    return ["ok", len(outcome[1]), hashlib.sha256(text.encode("ascii")).hexdigest()]


def documented_reports(model: Any, lookup: Any) -> dict[str, Any]:
    """The public vendor facts of the registered providers that have quotas, and assessments.

    Evidence a deployment verified is shown as ``documented``. The service, plan, settings file,
    spending guard, documentation page, status, authentication and setting names describe a
    deployment and are left out, as are the providers without quotas. Assessments are digested
    (see :func:`assessment_digest`): ``registry_reports`` shows them in full.
    """
    profiles: list[dict[str, Any]] = []
    for item in lookup.PROVIDERS.values():
        if item.quotas:
            described = item.describe()
            described["capabilities"] = {
                name: "documented" if evidence == "verified" else evidence
                for name, evidence in described["capabilities"].items()
            }
            profiles.append({field: described[field] for field in PUBLIC_FIELDS})
    assessments = assessment_reports(model, lookup)
    return {
        "profiles": profiles,
        "assessments": {name: assessment_digest(item) for name, item in assessments.items()},
    }


# Frozen from the lab: registry_reports(lab, lab) with PROVIDERS = example_providers(lab).
EXAMPLE_REGISTRY_REPORTS: dict[str, Any] = {
    "providers": [
        {
            "provider": "example-object-store",
            "supplier": "Example Cloud",
            "service": "Example object storage (S3-compatible API)",
            "plan": "Example free tier",
            "env_file": ".env.example",
            "capabilities": {
                "object-storage": "verified",
                "relational-sql": "unknown",
                "transactions": "unknown",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "unknown",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "unknown",
                "full-text-search": "unknown",
                "document-store": "unknown",
                "change-streams": "unknown",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage",
                    "limit": 10000000000,
                    "unit": "bytes",
                    "period": "month-average",
                    "scope": "account",
                    "source": "https://example.invalid/pricing",
                    "note": "Example storage note.",
                },
                {
                    "metric": "class-a-operations",
                    "limit": 1000000,
                    "unit": "operations",
                    "period": "month",
                    "scope": "account",
                    "source": "https://example.invalid/pricing",
                },
                {
                    "metric": "egress",
                    "limit": 500000000.0,
                    "unit": "bytes",
                    "period": "rolling-7-days",
                    "scope": "account",
                    "source": "https://example.invalid/limits",
                },
            ],
            "spending_guard": "Example guard: usage beyond the free tier is refused.",
            "docs": "docs/example-object-store.md",
            "category": "object-storage",
            "engine": "example-s3",
            "status": "operational",
            "auth": "Example access keys, one pair per role",
            "credential_references": ["EXAMPLE_ACCESS_KEY_ID", "EXAMPLE_SECRET_ACCESS_KEY"],
        },
        {
            "provider": "example-sql",
            "supplier": "Example Databases",
            "service": "Example serverless SQL (database example_db)",
            "plan": "Example plan with a $0 limit",
            "env_file": ".env.example-sql",
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "verified",
                "transactions": "verified",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "documented",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "documented",
                "full-text-search": "documented",
                "document-store": "unsupported",
                "change-streams": "unknown",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage",
                    "limit": 5368709120,
                    "unit": "bytes",
                    "period": "instant",
                    "scope": "project",
                    "source": "https://example.invalid/limits",
                    "note": "Writes fail when it is exceeded.",
                },
                {
                    "metric": "compute",
                    "limit": 100,
                    "unit": "cu-hours",
                    "period": "month",
                    "scope": "project",
                    "source": "https://example.invalid/pricing",
                },
                {
                    "metric": "connections",
                    "limit": 400,
                    "unit": "connections",
                    "period": "instant",
                    "scope": "instance",
                    "source": "https://example.invalid/limits",
                },
            ],
            "spending_guard": "Example guard: the monthly limit stays at $0.",
            "docs": "docs/example-sql.md",
            "category": "relational",
            "engine": "example-sql",
            "status": "unverified",
            "auth": "Example reader and writer users",
            "credential_references": ["EXAMPLE_READER_USER", "EXAMPLE_READER_PASSWORD"],
        },
        {
            "provider": "example-local",
            "supplier": "Example Software",
            "service": "Example local document store",
            "plan": "Self-hosted",
            "env_file": None,
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "unknown",
                "transactions": "unknown",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "unknown",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "unknown",
                "full-text-search": "unknown",
                "document-store": "documented",
                "change-streams": "unknown",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [],
            "spending_guard": "Runs locally.",
            "docs": "docs/example-local.md",
            "category": "document",
            "engine": "example-documents",
            "status": "local",
            "auth": "Example loopback connection",
            "credential_references": [],
        },
        {
            "provider": "example-inactive-broker",
            "supplier": "Example Cloud",
            "service": "Example broker (not provisioned)",
            "plan": "Not provisioned",
            "env_file": ".env.example",
            "capabilities": {
                "object-storage": "documented",
                "relational-sql": "unknown",
                "transactions": "unknown",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "unknown",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "unknown",
                "full-text-search": "unknown",
                "document-store": "unknown",
                "change-streams": "unknown",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "documented",
            },
            "quotas": [
                {
                    "metric": "messages",
                    "limit": 10000000,
                    "unit": "messages",
                    "period": "month",
                    "scope": "project",
                    "source": "https://example.invalid/pricing",
                }
            ],
            "spending_guard": "Inactive.",
            "docs": "docs/example-broker.md",
            "category": "event-broker",
            "engine": "example-broker",
            "status": "inactive",
            "auth": "",
            "credential_references": [],
        },
        {
            "provider": "another-example-documents",
            "supplier": "Another Example",
            "service": "Another example document database",
            "plan": "Free",
            "env_file": ".env.another-example",
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "unsupported",
                "transactions": "documented",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "verified",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "unknown",
                "full-text-search": "documented",
                "document-store": "verified",
                "change-streams": "documented",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage",
                    "limit": 1073741824,
                    "unit": "bytes",
                    "period": "instant",
                    "scope": "database",
                    "source": "https://example.invalid/pricing",
                    "note": "Documents plus index entries.",
                },
                {
                    "metric": "document-reads",
                    "limit": 50000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "scope": "project",
                    "source": "https://example.invalid/pricing",
                },
            ],
            "spending_guard": "Example guard: no billing account.",
            "docs": "docs/another-example.md",
            "category": "document",
            "engine": "example-documents",
            "status": "operational",
            "auth": "Example database user",
            "credential_references": ["ANOTHER_EXAMPLE_USERNAME"],
        },
    ],
    "capabilities": {
        "object-storage": [{"provider": "example-object-store", "evidence": "verified"}],
        "relational-sql": [{"provider": "example-sql", "evidence": "verified"}],
        "transactions": [
            {"provider": "example-sql", "evidence": "verified"},
            {"provider": "another-example-documents", "evidence": "documented"},
        ],
        "distributed-transactions": [],
        "columnar-analytics": [],
        "json-documents": [
            {"provider": "another-example-documents", "evidence": "verified"},
            {"provider": "example-sql", "evidence": "documented"},
        ],
        "vector-storage": [],
        "vector-similarity": [],
        "vector-index": [{"provider": "example-sql", "evidence": "documented"}],
        "full-text-search": [
            {"provider": "another-example-documents", "evidence": "documented"},
            {"provider": "example-sql", "evidence": "documented"},
        ],
        "document-store": [
            {"provider": "another-example-documents", "evidence": "verified"},
            {"provider": "example-local", "evidence": "documented"},
        ],
        "change-streams": [{"provider": "another-example-documents", "evidence": "documented"}],
        "hybrid-execution": [],
        "iceberg-tables": [],
        "ducklake-tables": [],
        "event-broker": [],
    },
    "lookups": [
        ["ok", True],
        ["ok", True],
        ["ok", True],
        ["ok", True],
        ["ok", True],
        [
            "error",
            "KeyError",
            "\"Unknown provider 'nowhere'; known: another-example-documents, "
            'example-inactive-broker, example-local, example-object-store, example-sql."',
        ],
        [
            "error",
            "KeyError",
            "\"Unknown provider ''; known: another-example-documents, example-inactive-broker, "
            'example-local, example-object-store, example-sql."',
        ],
        [
            "error",
            "KeyError",
            "\"Unknown provider 'EXAMPLE-SQL'; known: another-example-documents, "
            'example-inactive-broker, example-local, example-object-store, example-sql."',
        ],
    ],
    "assessments": {
        "none": [
            "ok",
            [
                {
                    "provider": "example-object-store",
                    "metric": "storage",
                    "limit": 10000000000,
                    "unit": "bytes",
                    "period": "month-average",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "example-object-store",
                    "metric": "class-a-operations",
                    "limit": 1000000,
                    "unit": "operations",
                    "period": "month",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "example-object-store",
                    "metric": "egress",
                    "limit": 500000000.0,
                    "unit": "bytes",
                    "period": "rolling-7-days",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/limits",
                },
                {
                    "provider": "example-sql",
                    "metric": "storage",
                    "limit": 5368709120,
                    "unit": "bytes",
                    "period": "instant",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/limits",
                },
                {
                    "provider": "example-sql",
                    "metric": "compute",
                    "limit": 100,
                    "unit": "cu-hours",
                    "period": "month",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "example-sql",
                    "metric": "connections",
                    "limit": 400,
                    "unit": "connections",
                    "period": "instant",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/limits",
                },
                {
                    "provider": "example-inactive-broker",
                    "metric": "messages",
                    "limit": 10000000,
                    "unit": "messages",
                    "period": "month",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "another-example-documents",
                    "metric": "storage",
                    "limit": 1073741824,
                    "unit": "bytes",
                    "period": "instant",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "another-example-documents",
                    "metric": "document-reads",
                    "limit": 50000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "used": None,
                    "basis": None,
                    "ratio": None,
                    "action": "unknown",
                    "confirms_capacity": False,
                    "method": None,
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
            ],
        ],
        "sweep": [
            "ok",
            [
                {
                    "provider": "example-object-store",
                    "metric": "storage",
                    "limit": 10000000000,
                    "unit": "bytes",
                    "period": "month-average",
                    "used": 0,
                    "basis": "measured",
                    "ratio": 0.0,
                    "action": "ok",
                    "confirms_capacity": True,
                    "method": "example-method-0",
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "example-object-store",
                    "metric": "class-a-operations",
                    "limit": 1000000,
                    "unit": "operations",
                    "period": "month",
                    "used": 500000.0,
                    "basis": "lower-bound",
                    "ratio": 0.5,
                    "action": "ok",
                    "confirms_capacity": False,
                    "method": "example-method-1",
                    "measured_at": "2026-12-06T00:00:00Z",
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "example-object-store",
                    "metric": "egress",
                    "limit": 500000000.0,
                    "unit": "bytes",
                    "period": "rolling-7-days",
                    "used": 349950000.0,
                    "basis": "estimated",
                    "ratio": 0.6999,
                    "action": "ok",
                    "confirms_capacity": False,
                    "method": "example-method-2",
                    "measured_at": None,
                    "source": "https://example.invalid/limits",
                },
                {
                    "provider": "example-sql",
                    "metric": "storage",
                    "limit": 5368709120,
                    "unit": "bytes",
                    "period": "instant",
                    "used": 3758096384.0,
                    "basis": "measured",
                    "ratio": 0.7,
                    "action": "info",
                    "confirms_capacity": True,
                    "method": "example-method-3",
                    "measured_at": "2026-12-06T00:00:00Z",
                    "source": "https://example.invalid/limits",
                },
                {
                    "provider": "example-sql",
                    "metric": "compute",
                    "limit": 100,
                    "unit": "cu-hours",
                    "period": "month",
                    "used": 84.99,
                    "basis": "lower-bound",
                    "ratio": 0.8499,
                    "action": "info",
                    "confirms_capacity": False,
                    "method": "example-method-4",
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "example-sql",
                    "metric": "connections",
                    "limit": 400,
                    "unit": "connections",
                    "period": "instant",
                    "used": 340.0,
                    "basis": "estimated",
                    "ratio": 0.85,
                    "action": "restrict-large",
                    "confirms_capacity": False,
                    "method": "example-method-5",
                    "measured_at": "2026-12-06T00:00:00Z",
                    "source": "https://example.invalid/limits",
                },
                {
                    "provider": "example-inactive-broker",
                    "metric": "messages",
                    "limit": 10000000,
                    "unit": "messages",
                    "period": "month",
                    "used": 9499000.0,
                    "basis": "measured",
                    "ratio": 0.9499,
                    "action": "restrict-large",
                    "confirms_capacity": False,
                    "method": "example-method-6",
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "another-example-documents",
                    "metric": "storage",
                    "limit": 1073741824,
                    "unit": "bytes",
                    "period": "instant",
                    "used": 1020054732.8,
                    "basis": "lower-bound",
                    "ratio": 0.95,
                    "action": "stop-non-essential",
                    "confirms_capacity": False,
                    "method": "example-method-7",
                    "measured_at": "2026-12-06T00:00:00Z",
                    "source": "https://example.invalid/pricing",
                },
                {
                    "provider": "another-example-documents",
                    "metric": "document-reads",
                    "limit": 50000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "used": 60000.0,
                    "basis": "estimated",
                    "ratio": 1.2,
                    "action": "stop-non-essential",
                    "confirms_capacity": False,
                    "method": "example-method-8",
                    "measured_at": None,
                    "source": "https://example.invalid/pricing",
                },
            ],
        ],
        "unknown-provider": [
            "error",
            "KeyError",
            "\"Unknown provider 'nowhere' in measurements.\"",
        ],
        "unknown-provider-and-metric": [
            "error",
            "KeyError",
            "\"Unknown provider 'nowhere' in measurements.\"",
        ],
        "unknown-metric": [
            "error",
            "KeyError",
            "\"example-object-store has no quota named 'nothing'.\"",
        ],
        "wrong-unit": [
            "error",
            "ValueError",
            "example-object-store storage must be measured in bytes.",
        ],
        "wrong-unit-and-negative": [
            "error",
            "ValueError",
            "example-object-store storage must be measured in bytes.",
        ],
        "negative": ["error", "ValueError", "example-object-store storage cannot be negative."],
        "duplicate": [
            "error",
            "ValueError",
            "Duplicate measurement for example-object-store storage.",
        ],
        "duplicate-not-measured": [
            "error",
            "ValueError",
            "Duplicate measurement for example-object-store storage.",
        ],
        "valid-then-invalid": [
            "error",
            "KeyError",
            "\"example-object-store has no quota named 'nothing'.\"",
        ],
    },
}

# Frozen from the lab: documented_reports(lab, lab) over the lab's own PROVIDERS.
LAB_REGISTRY_DOCUMENTED: dict[str, Any] = {
    "profiles": [
        {
            "provider": "cloudflare-r2",
            "supplier": "Cloudflare",
            "capabilities": {
                "object-storage": "documented",
                "relational-sql": "unknown",
                "transactions": "unknown",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "unknown",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "unknown",
                "full-text-search": "unknown",
                "document-store": "unknown",
                "change-streams": "unknown",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage",
                    "limit": 10000000000,
                    "unit": "bytes",
                    "period": "month-average",
                    "scope": "account",
                    "source": "https://developers.cloudflare.com/r2/pricing/",
                    "note": "10 GB-month of Standard storage.",
                },
                {
                    "metric": "class-a-operations",
                    "limit": 1000000,
                    "unit": "operations",
                    "period": "month",
                    "scope": "account",
                    "source": "https://developers.cloudflare.com/r2/pricing/",
                    "note": "Writes, lists and other mutating operations.",
                },
                {
                    "metric": "class-b-operations",
                    "limit": 10000000,
                    "unit": "operations",
                    "period": "month",
                    "scope": "account",
                    "source": "https://developers.cloudflare.com/r2/pricing/",
                    "note": "Reads (GET/HEAD).",
                },
            ],
            "category": "object-storage",
            "engine": "r2",
        },
        {
            "provider": "neon",
            "supplier": "Neon",
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "documented",
                "transactions": "documented",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "documented",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "unknown",
                "full-text-search": "documented",
                "document-store": "unknown",
                "change-streams": "unknown",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage",
                    "limit": 1000000000,
                    "unit": "bytes",
                    "period": "instant",
                    "scope": "project",
                    "source": "https://neon.com/docs/introduction/plans",
                    "note": "Writes fail when the project exceeds its storage allowance.",
                },
                {
                    "metric": "compute",
                    "limit": 100,
                    "unit": "cu-hours",
                    "period": "month",
                    "scope": "project",
                    "source": "https://neon.com/docs/introduction/plans",
                    "note": "Compute is suspended (SQLSTATE 53000) when exhausted.",
                },
                {
                    "metric": "network-transfer",
                    "limit": 5000000000,
                    "unit": "bytes",
                    "period": "month",
                    "scope": "project",
                    "source": "https://neon.com/docs/introduction/plans",
                },
                {
                    "metric": "branches",
                    "limit": 10,
                    "unit": "branches",
                    "period": "instant",
                    "scope": "project",
                    "source": "https://neon.com/docs/introduction/plans",
                },
            ],
            "category": "relational",
            "engine": "postgresql",
        },
        {
            "provider": "tidb-starter",
            "supplier": "PingCAP",
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "documented",
                "transactions": "documented",
                "distributed-transactions": "documented",
                "columnar-analytics": "documented",
                "json-documents": "documented",
                "vector-storage": "documented",
                "vector-similarity": "documented",
                "vector-index": "documented",
                "full-text-search": "documented",
                "document-store": "unknown",
                "change-streams": "unknown",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "row-storage",
                    "limit": 5368709120,
                    "unit": "bytes",
                    "period": "instant",
                    "scope": "instance",
                    "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",
                    "note": "Free allowance for each of the first five instances.",
                },
                {
                    "metric": "columnar-storage",
                    "limit": 5368709120,
                    "unit": "bytes",
                    "period": "instant",
                    "scope": "instance",
                    "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",
                    "note": "TiFlash replicas; Starter keeps two replicas of each table.",
                },
                {
                    "metric": "request-units",
                    "limit": 50000000,
                    "unit": "request-units",
                    "period": "month",
                    "scope": "instance",
                    "source": "https://docs.pingcap.com/tidbcloud/tidb-cloud-billing/",
                    "note": "New connections are refused when exhausted at $0.",
                },
                {
                    "metric": "connections",
                    "limit": 400,
                    "unit": "connections",
                    "period": "instant",
                    "scope": "instance",
                    "source": "https://docs.pingcap.com/tidbcloud/serverless-limitations/",
                },
            ],
            "category": "relational",
            "engine": "tidb",
        },
        {
            "provider": "mongodb-atlas",
            "supplier": "MongoDB",
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "unsupported",
                "transactions": "documented",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "documented",
                "vector-storage": "documented",
                "vector-similarity": "documented",
                "vector-index": "documented",
                "full-text-search": "documented",
                "document-store": "documented",
                "change-streams": "documented",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage",
                    "limit": 500000000.0,
                    "unit": "bytes",
                    "period": "instant",
                    "scope": "cluster",
                    "source": "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",
                    "note": "Documented as 0.5 GB; writes are refused once it is exceeded.",
                },
                {
                    "metric": "connections",
                    "limit": 500,
                    "unit": "connections",
                    "period": "instant",
                    "scope": "cluster",
                    "source": "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",
                },
                {
                    "metric": "operations-per-second",
                    "limit": 100,
                    "unit": "operations",
                    "period": "second",
                    "scope": "cluster",
                    "source": "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",
                    "note": "Operations beyond the rate are throttled.",
                },
                {
                    "metric": "data-transfer-in",
                    "limit": 10000000000,
                    "unit": "bytes",
                    "period": "rolling-7-days",
                    "scope": "cluster",
                    "source": "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",
                },
                {
                    "metric": "data-transfer-out",
                    "limit": 10000000000,
                    "unit": "bytes",
                    "period": "rolling-7-days",
                    "scope": "cluster",
                    "source": "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",
                },
                {
                    "metric": "databases",
                    "limit": 100,
                    "unit": "databases",
                    "period": "instant",
                    "scope": "cluster",
                    "source": "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",
                },
                {
                    "metric": "collections",
                    "limit": 500,
                    "unit": "collections",
                    "period": "instant",
                    "scope": "cluster",
                    "source": "https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/",
                },
                {
                    "metric": "search-indexes",
                    "limit": 3,
                    "unit": "indexes",
                    "period": "instant",
                    "scope": "cluster",
                    "source": "https://www.mongodb.com/docs/atlas/atlas-search/limitations/",
                    "note": "Atlas Search and Vector Search indexes combined.",
                },
            ],
            "category": "document",
            "engine": "mongodb",
        },
        {
            "provider": "motherduck",
            "supplier": "MotherDuck",
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "documented",
                "transactions": "documented",
                "distributed-transactions": "unknown",
                "columnar-analytics": "documented",
                "json-documents": "documented",
                "vector-storage": "documented",
                "vector-similarity": "documented",
                "vector-index": "unknown",
                "full-text-search": "unknown",
                "document-store": "unsupported",
                "change-streams": "unknown",
                "hybrid-execution": "documented",
                "iceberg-tables": "documented",
                "ducklake-tables": "documented",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage",
                    "limit": 10000000000,
                    "unit": "bytes",
                    "period": "month-average",
                    "scope": "organization",
                    "source": "https://motherduck.com/pricing/",
                    "note": "10 GB included on Lite.",
                },
                {
                    "metric": "compute",
                    "limit": 10,
                    "unit": "cu-hours",
                    "period": "month",
                    "scope": "organization",
                    "source": "https://motherduck.com/docs/about-motherduck/billing/pricing/",
                    "note": "10 Compute Unit hours of Pulse per month.",
                },
                {
                    "metric": "users",
                    "limit": 3,
                    "unit": "users",
                    "period": "instant",
                    "scope": "organization",
                    "source": "https://motherduck.com/docs/about-motherduck/billing/pricing/",
                },
                {
                    "metric": "service-accounts",
                    "limit": 2,
                    "unit": "accounts",
                    "period": "instant",
                    "scope": "organization",
                    "source": "https://motherduck.com/docs/about-motherduck/billing/pricing/",
                },
            ],
            "category": "analytical",
            "engine": "duckdb",
        },
        {
            "provider": "bigquery",
            "supplier": "Google Cloud",
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "documented",
                "transactions": "unsupported",
                "distributed-transactions": "unknown",
                "columnar-analytics": "documented",
                "json-documents": "documented",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "unknown",
                "full-text-search": "documented",
                "document-store": "unsupported",
                "change-streams": "unknown",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unsupported",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage-lifetime",
                    "limit": 10737418240,
                    "unit": "bytes",
                    "period": "lifetime",
                    "scope": "project",
                    "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",
                    "note": "A lifetime Sandbox allowance: deleting or expiring data does "
                    "not refund it.",
                },
                {
                    "metric": "query-bytes",
                    "limit": 1099511627776,
                    "unit": "bytes",
                    "period": "month",
                    "scope": "project",
                    "source": "https://docs.cloud.google.com/bigquery/docs/sandbox",
                    "note": "1 TiB of processed query data per month; at least 10 MiB per "
                    "table per query.",
                },
            ],
            "category": "analytical",
            "engine": "bigquery",
        },
        {
            "provider": "firestore",
            "supplier": "Google Cloud",
            "capabilities": {
                "object-storage": "unknown",
                "relational-sql": "unsupported",
                "transactions": "documented",
                "distributed-transactions": "unknown",
                "columnar-analytics": "unknown",
                "json-documents": "documented",
                "vector-storage": "unknown",
                "vector-similarity": "unknown",
                "vector-index": "unknown",
                "full-text-search": "unsupported",
                "document-store": "documented",
                "change-streams": "documented",
                "hybrid-execution": "unknown",
                "iceberg-tables": "unknown",
                "ducklake-tables": "unknown",
                "event-broker": "unknown",
            },
            "quotas": [
                {
                    "metric": "storage",
                    "limit": 1073741824,
                    "unit": "bytes",
                    "period": "instant",
                    "scope": "database",
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                    "note": "Documents plus index entries.",
                },
                {
                    "metric": "document-reads",
                    "limit": 50000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "scope": "project",
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                    "note": "Resets at midnight Pacific time; every query costs at least one read.",
                },
                {
                    "metric": "document-writes",
                    "limit": 20000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "scope": "project",
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                    "note": "Resets at midnight Pacific time.",
                },
                {
                    "metric": "document-deletes",
                    "limit": 20000,
                    "unit": "operations",
                    "period": "day-pacific",
                    "scope": "project",
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                    "note": "Resets at midnight Pacific time.",
                },
                {
                    "metric": "outbound-transfer",
                    "limit": 10737418240,
                    "unit": "bytes",
                    "period": "month",
                    "scope": "project",
                    "source": "https://firebase.google.com/docs/firestore/pricing",
                },
            ],
            "category": "document",
            "engine": "firestore",
        },
    ],
    "assessments": {
        "none": ["ok", 30, "29138cfc99b24e6571cab2810617a7ce390f1cd0fa19e2182e25a37f0394c37b"],
        "sweep": ["ok", 30, "84a54b572f53d501861d1214250cedb12a4312ac693a3ace0c1c8efeb0af0c98"],
        "unknown-provider": [
            "error",
            "KeyError",
            "\"Unknown provider 'nowhere' in measurements.\"",
        ],
        "unknown-provider-and-metric": [
            "error",
            "KeyError",
            "\"Unknown provider 'nowhere' in measurements.\"",
        ],
        "unknown-metric": ["error", "KeyError", "\"cloudflare-r2 has no quota named 'nothing'.\""],
        "wrong-unit": ["error", "ValueError", "cloudflare-r2 storage must be measured in bytes."],
        "wrong-unit-and-negative": [
            "error",
            "ValueError",
            "cloudflare-r2 storage must be measured in bytes.",
        ],
        "negative": ["error", "ValueError", "cloudflare-r2 storage cannot be negative."],
        "duplicate": ["error", "ValueError", "Duplicate measurement for cloudflare-r2 storage."],
        "duplicate-not-measured": [
            "error",
            "ValueError",
            "Duplicate measurement for cloudflare-r2 storage.",
        ],
        "valid-then-invalid": [
            "error",
            "KeyError",
            "\"cloudflare-r2 has no quota named 'nothing'.\"",
        ],
    },
}


@pytest.fixture
def empty_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nothing registered and no loaders; the registry is restored after the test."""
    monkeypatch.setattr(provider_registry, "REGISTRATIONS", ExtensionPoint("test providers"))
    monkeypatch.setattr(provider_registry, "_registered", {})


@pytest.mark.usefixtures("empty_registry")
@pytest.mark.parametrize("route", ["install_providers", "loader"])
def test_registry_reports_for_the_same_providers_are_the_lab_s(route: str) -> None:
    """Registered directly, or by a loader as the lab will, the providers give the lab's bytes."""
    providers = example_providers(core_providers)
    if route == "loader":
        provider_registry.REGISTRATIONS.add_loader(
            lambda: provider_registry.install_providers(providers)
        )
    else:
        provider_registry.install_providers(providers)
    _frozen(registry_reports(core_providers, provider_registry), EXAMPLE_REGISTRY_REPORTS)


@pytest.mark.usefixtures("empty_registry")
@pytest.mark.parametrize("with_quotaless", [False, True], ids=["profiles", "with-quotaless"])
def test_the_documented_profiles_reproduce_the_lab_registry_s_public_bytes(
    with_quotaless: bool,
) -> None:
    """Providers without quotas, such as the lab's local and inactive ones, change nothing."""
    providers = dict(documented.PROFILES)
    if with_quotaless:
        local = example_providers(core_providers)["example-local"]
        extra = [replace(local, provider_id=f"example-local-{index}") for index in range(4)]
        names = list(providers)
        providers = {
            item.provider_id: item
            for item in [
                extra[0],
                *(providers[name] for name in names[:5]),
                extra[1],
                *(providers[name] for name in names[5:]),
                extra[2],
                extra[3],
            ]
        }
    provider_registry.install_providers(providers)
    _frozen(documented_reports(core_providers, provider_registry), LAB_REGISTRY_DOCUMENTED)


def test_every_registry_scenario_is_frozen() -> None:
    names = set(EXAMPLE_REGISTRY_REPORTS["assessments"])
    assert names == set(LAB_REGISTRY_DOCUMENTED["assessments"])
    assert [item["provider"] for item in EXAMPLE_REGISTRY_REPORTS["providers"]] == list(
        example_providers(core_providers)
    )
    assert [item["provider"] for item in LAB_REGISTRY_DOCUMENTED["profiles"]] == list(
        documented.PROFILES
    )
    assert set(EXAMPLE_REGISTRY_REPORTS["capabilities"]) == {
        item.value for item in core_providers.Capability
    }


# MySQL publication and the Parquet row reader.
#
# The scenarios below drive relational.mysql (client, types and publication) and parquet: the
# client and the publication against recording stand-ins for the pymysql module and for its
# connections and cursors, and the row reader against small Parquet files written with pyarrow.
# Each case is a log, in order, of every call made on the stand-ins (arguments shown by repr, a
# TLS context by its settings) and of what each step returned or raised, or a table of inputs
# and outcomes. The same code was run against the lab's mysql/client.py, mysql/types.py,
# mysql/publication.py and parquet_rows.py, with config/tidb.py for the settings, at
# SOURCE_COMMIT, and what it produced there is frozen in MYSQL_FROZEN.


class _DriverError(Exception):
    """Shaped like a PyMySQL error: ``args == (code, message)``."""


MYSQL_SERVER_TEXT = "Access denied for user 'Ab12Cd34Ef56Gh7.root'@'10.0.0.1' (using password: YES)"
"""Server text that a sanitised error must never repeat."""


def _outcome(function: Callable[[], Any]) -> str:
    """What ``function()`` returned or raised, as one log line."""
    log = _Log()
    log.step(function)
    return log.log[0]


def _tls(value: Any) -> Any:
    """A TLS context as its settings (an ``ssl.SSLContext`` has no stable repr); else ``value``."""
    if not isinstance(value, ssl.SSLContext):
        return value
    return _Shown(
        f"SSLContext(protocol={value.protocol.name}, "
        f"minimum_version={value.minimum_version.name}, "
        f"maximum_version={value.maximum_version.name}, "
        f"check_hostname={value.check_hostname}, verify_mode={value.verify_mode.name})"
    )


class _FakeCursor:
    """A PyMySQL cursor of a :class:`_FakeMySQL` connection, recording into its log."""

    def __init__(self, connection: _FakeMySQL) -> None:
        self.connection = connection
        self.rowcount = -1
        self.rows: tuple[tuple[Any, ...], ...] = ()

    def execute(self, *args: Any, **kwargs: Any) -> int:
        self.connection.record("execute", *args, **kwargs)
        results = self.connection.results
        self.rows = tuple(results.pop(0)) if results else ()
        self.rowcount = len(self.rows)
        return self.rowcount

    def executemany(self, *args: Any, **kwargs: Any) -> int:
        self.connection.record("executemany", *args, **kwargs)
        self.rowcount = len(args[1]) - self.connection.short_by
        return self.rowcount

    def fetchall(self, *args: Any, **kwargs: Any) -> tuple[tuple[Any, ...], ...]:
        self.connection.record("fetchall", *args, **kwargs)
        return self.rows

    def close(self, *args: Any, **kwargs: Any) -> None:
        self.connection.record("cursor.close", *args, **kwargs)


class _FakeMySQL:
    """A PyMySQL connection named ``name``, recording every call into ``log``.

    Each ``execute`` on its cursors takes the next of ``results`` (no rows once they run out),
    which ``fetchall`` returns; ``executemany`` reports ``short_by`` fewer rows than it got.
    """

    def __init__(
        self,
        log: _Log,
        name: str,
        results: list[list[tuple[Any, ...]]] | None = None,
        short_by: int = 0,
    ) -> None:
        self.log = log
        self.name = name
        self.results: list[list[tuple[Any, ...]]] = [] if results is None else results
        self.short_by = short_by

    def record(self, method: str, *args: Any, **kwargs: Any) -> None:
        self.log.record(f"{self.name}.{method}", *args, **kwargs)

    def cursor(self, *args: Any, **kwargs: Any) -> _FakeCursor:
        self.record("cursor", *args, **kwargs)
        return _FakeCursor(self)

    def begin(self, *args: Any, **kwargs: Any) -> None:
        self.record("begin", *args, **kwargs)

    def commit(self, *args: Any, **kwargs: Any) -> None:
        self.record("commit", *args, **kwargs)

    def rollback(self, *args: Any, **kwargs: Any) -> None:
        self.record("rollback", *args, **kwargs)

    def ping(self, *args: Any, **kwargs: Any) -> None:
        self.record("ping", *args, **kwargs)

    def close(self, *args: Any, **kwargs: Any) -> None:
        self.record("close", *args, **kwargs)


class _FakePyMySQL(_Log):
    """The ``pymysql`` module: ``connect`` records its arguments and opens a connection."""

    def connect(self, *args: Any, **kwargs: Any) -> _FakeMySQL:
        self.record("connect", *args, **{key: _tls(item) for key, item in kwargs.items()})
        return _FakeMySQL(self, "connection")


def _mysql_client(modules: Any, log: _Log, *connections: _FakeMySQL, **options: Any) -> Any:
    """A ``MySQLClient`` whose connector opens ``connections`` in turn, logging each."""
    queue = list(connections)

    def connect() -> _FakeMySQL:
        connection = queue.pop(0)
        connection.record("connect")
        return connection

    return modules.client.MySQLClient(connect, **options)


# Types: logical column types (each as a plain and as a key column) and server column types.
MYSQL_LOGICAL_TYPES = [
    "VARCHAR",
    "varchar",
    " Varchar ",
    "SMALLINT",
    "INTEGER",
    "integer",
    "BIGINT",
    "DOUBLE",
    "DATE",
    "BOOLEAN",
    "TIMESTAMP",
    "JSON",
    "DECIMAL(18, 3)",
    "decimal(18,3)",
    "DECIMAL(18,  3)",
    "DECIMAL(65,30)",
    "DECIMAL(65,0)",
    "DECIMAL(1,1)",
    "DECIMAL(01,0)",
    "DECIMAL(66,2)",
    "DECIMAL(0,0)",
    "DECIMAL(10,11)",
    "DECIMAL(100,2)",
    "DECIMAL(5)",
    "DECIMAL",
    "INT",
    "FLOAT",
    "TEXT",
    "DATETIME",
    "GEOMETRY",
    "VECTOR(8)",
    "",
]
MYSQL_COLUMN_TYPES = [
    "int(11)",
    "INT",
    "int unsigned",
    "tinyint(1)",
    "TINYINT(1)",
    "tinyint(4)",
    "tinyint(1) unsigned",
    "boolean",
    "bool",
    " BOOLEAN ",
    "varchar(255)",
    "VARCHAR(255)",
    "char(64)",
    "text",
    "tinytext",
    "mediumtext",
    "longtext",
    "smallint(6)",
    "mediumint(9)",
    "bigint(20) unsigned",
    "integer",
    "double",
    "double(10,2)",
    "float",
    "real",
    "decimal(18,3)",
    "date",
    "datetime(6)",
    "timestamp",
    "json",
    "vector(8)",
    "blob",
    "time",
    "year(4)",
    "enum('a','b')",
    "",
]


def mysql_types(modules: Any, root: Path) -> dict[str, Any]:
    """``mysql_type`` as a plain and as a key column, ``family`` and the key length."""
    types = modules.types
    return {
        "mysql_type": {
            logical: _outcome(partial(types.mysql_type, logical)) for logical in MYSQL_LOGICAL_TYPES
        },
        "mysql_type, key column": {
            logical: _outcome(partial(types.mysql_type, logical, key=True))
            for logical in MYSQL_LOGICAL_TYPES
        },
        "family": {column_type: types.family(column_type) for column_type in MYSQL_COLUMN_TYPES},
        "key_varchar": {"KEY_VARCHAR": types.KEY_VARCHAR},
    }


# Client helpers: identifiers, the read-only statement check, error sanitising and conversion.
MYSQL_IDENTIFIERS = [
    "observations__0123456789ab",
    "observations__0123456789ab_r9",
    "a",
    "_x",
    "A1_b2",
    "x" * 64,
    "x" * 65,
    "",
    "1abc",
    "a`b",
    "a b",
    "a-b",
    "a.b",
    "t; DROP",
    "naïve",
    "a\n",
]
MYSQL_READ_CHECKS = [
    "SELECT 1",
    "select 1",
    "SELECT 1;",
    "SELECT 1 ;  ",
    "SELECT 1;;",
    "  /* note */ select * from t where a = %s;",
    "/* a */ -- b\n# c\nSELECT 1",
    "-- comment\nSHOW TABLES",
    "SHOW CREATE TABLE t",
    "SHOW TABLES; DROP TABLE t",
    "WITH x AS (SELECT 1) SELECT * FROM x",
    "WITH x AS (SELECT 1) DELETE FROM t",
    "WITH x AS (SELECT 1) SELECT * FROM x FOR UPDATE",
    "EXPLAIN SELECT * FROM t",
    "EXPLAIN",
    "EXPLAIN DELETE FROM t",
    "EXPLAIN FORMAT=JSON SELECT 1",
    "EXPLAIN ANALYZE SELECT * FROM t",
    "explain analyze select 1",
    "EXPLAIN ANALYZE",
    "EXPLAIN ANALYZE DELETE FROM t",
    "EXPLAIN ANALYZE SELECT 1 FOR UPDATE",
    "EXPLAIN ANALYZE EXPLAIN ANALYZE SELECT 1",
    "DESCRIBE t",
    "DESC t",
    "INSERT INTO t VALUES (1)",
    "UPDATE t SET a = 1",
    "REPLACE INTO t VALUES (1)",
    "SELECT 1; DROP TABLE t",
    "SELECT * FROM t FOR UPDATE",
    "SELECT * FROM t FOR SHARE",
    "SELECT * FROM t LOCK IN SHARE MODE",
    "SELECT * INTO OUTFILE '/tmp/x' FROM t",
    "SELECT * INTO DUMPFILE '/tmp/x' FROM t",
    "SELECT 'insert' AS x",
    "SELECT `update` FROM t",
    "SELECT * FROM t WHERE a = ';'",
    "SELECT GET_LOCK('a', 1)",
    "SET SESSION x = 1",
    "CALL p()",
    "LOAD DATA INFILE 'x' INTO TABLE t",
    "HANDLER t OPEN",
    "TABLE t",
    "VALUES ROW(1)",
    "(SELECT 1)",
    "SELECT\n1",
    "/* only a comment */",
    "",
    "  ",
]
MYSQL_ERROR_CODES = [
    1040,
    1044,
    1045,
    1049,
    1050,
    1054,
    1062,
    1064,
    1105,
    1142,
    1143,
    1146,
    1205,
    1213,
    1227,
    1290,
    1366,
    1406,
    1451,
    2003,
    2005,
    2006,
    2013,
    3024,
    8004,
    8022,
    8028,
    9007,
    0,
    1,
    -1,
    1048,
    2002,
    99999,
]
MYSQL_FAILURES: dict[str, Exception] = {
    "no code": _DriverError(MYSQL_SERVER_TEXT),
    "no arguments": _DriverError(),
    "code as text": _DriverError("1045", MYSQL_SERVER_TEXT),
    "code True": _DriverError(True, MYSQL_SERVER_TEXT),
    "ssl error": ssl.SSLError("handshake failure"),
    "ssl error with a number": ssl.SSLError(1, "handshake failure"),
    "certificate": ssl.SSLCertVerificationError("certificate verify failed"),
    "timeout": TimeoutError("timed out after 10 s"),
    "connection reset": ConnectionResetError("reset by 10.0.0.1"),
    "connection refused with errno": ConnectionRefusedError(111, "refused by 10.0.0.1"),
    "os error": OSError("no route to 10.0.0.1"),
    "value error": ValueError(MYSQL_SERVER_TEXT),
    "key error": KeyError("password"),
    "runtime error": RuntimeError(),
}
MYSQL_INTEGERS: list[tuple[Any, int | None]] = [
    (0, None),
    (12, None),
    (-3, None),
    (2**70, None),
    (Decimal("12"), None),
    (Decimal("12.000"), None),
    (Decimal("-0"), None),
    (Decimal("1.5"), None),
    ("42", None),
    ("-7", None),
    ("007", None),
    ("--7", None),
    (" 7", None),
    ("1.0", None),
    ("x", None),
    ("", None),
    (True, None),
    (False, None),
    (1.0, None),
    (1.5, None),
    (None, None),
    (None, 0),
    (None, 5),
    (7, 5),
    ("", 5),
    (b"1", None),
]
MYSQL_TIMEOUTS: list[dict[str, Any]] = [
    {},
    {"statement_ms": 5_000, "lock_wait_seconds": 7},
    {
        "connect_seconds": 1,
        "read_seconds": 2,
        "write_seconds": 3,
        "statement_ms": 86_400_000,
        "lock_wait_seconds": 1,
    },
    {"connect_seconds": 0},
    {"read_seconds": -1},
    {"write_seconds": 86_400_001},
    {"statement_ms": True},
    {"lock_wait_seconds": 1.5},
    {"connect_seconds": "10"},
]


def _init_command(client: Any, limits: dict[str, Any]) -> Any:
    return client.Timeouts(**limits).init_command()


def _sanitised(modules: Any, operation: str, error: Exception) -> str:
    result = modules.client.sanitise(operation, error)
    return f"{type(result).__name__}: {result}"


def mysql_helpers(modules: Any, root: Path) -> dict[str, Any]:
    """Identifier quoting, the read-only check, sanitised errors, ``as_int`` and timeouts."""
    client = modules.client
    error = client.MySQLError("query", "a category", 1205)
    violation = client.ReadOnlyViolation()
    return {
        "quote_identifier": {
            name: _outcome(partial(client.quote_identifier, name)) for name in MYSQL_IDENTIFIERS
        },
        "is_read_only_statement": {
            sql: client.is_read_only_statement(sql) for sql in MYSQL_READ_CHECKS
        },
        "sanitise codes": {
            code: _sanitised(modules, "query", _DriverError(code, MYSQL_SERVER_TEXT))
            for code in MYSQL_ERROR_CODES
        },
        "sanitise other errors": {
            name: _sanitised(modules, "connect", failure)
            for name, failure in MYSQL_FAILURES.items()
        },
        "sanitise passes a MySQLError through": [client.sanitise("other", error) is error],
        "errors": [
            [type(error).__name__, str(error), error.operation, error.category, error.code],
            [str(client.MySQLError("connect", "timed out")), client.MySQLError("x", "y").code],
            [
                type(violation).__name__,
                isinstance(violation, client.MySQLError),
                isinstance(error, RuntimeError),
                str(violation),
                violation.operation,
                violation.category,
                violation.code,
            ],
        ],
        "as_int": [
            [
                repr(value),
                default,
                _outcome(
                    partial(client.as_int, value)
                    if default is None
                    else partial(client.as_int, value, default=default)
                ),
            ]
            for value, default in MYSQL_INTEGERS
        ],
        "timeouts": [
            [
                limits,
                _outcome(partial(client.Timeouts, **limits)),
                _outcome(partial(_init_command, client, limits)),
            ]
            for limits in MYSQL_TIMEOUTS
        ],
    }


# Connecting: the pymysql.connect arguments for TiDB settings, and every connection failure.
MYSQL_CONNECTIONS: dict[str, tuple[str, dict[str, str], dict[str, int] | None, bool]] = {
    "cloud reader": ("reader", TIDB_BASE, None, True),
    "cloud writer, own timeouts": (
        "writer",
        TIDB_BASE,
        {
            "connect_seconds": 3,
            "read_seconds": 30,
            "write_seconds": 40,
            "statement_ms": 5_000,
            "lock_wait_seconds": 7,
        },
        True,
    ),
    "administrator without a database": ("admin", TIDB_BASE, None, False),
    "other host": (
        "reader",
        _with(TIDB_BASE, TIDB_HOST="db.example.org", TIDB_PORT="3306", TIDB_READER_USER="reader"),
        None,
        True,
    ),
    "loopback without TLS": (
        "reader",
        _with(
            TIDB_BASE,
            TIDB_HOST="127.0.0.1",
            TIDB_PORT="4001",
            TIDB_SSL_VERIFY_CERT="false",
            TIDB_SSL_VERIFY_IDENTITY="false",
            TIDB_READER_USER="reader",
        ),
        None,
        True,
    ),
    "loopback, TLS without host-name verification": (
        "writer",
        _with(
            TIDB_BASE, TIDB_HOST="localhost", TIDB_SSL_VERIFY_IDENTITY="no", TIDB_WRITER_USER="w"
        ),
        None,
        False,
    ),
}
MYSQL_CONNECT_FAILURES: dict[str, Exception] = {
    "access denied": _DriverError(1045, MYSQL_SERVER_TEXT),
    "unknown host": _DriverError(2005, MYSQL_SERVER_TEXT),
    "certificate": ssl.SSLCertVerificationError("certificate verify failed"),
    "timeout": TimeoutError(),
    "network": OSError("no route to 10.0.0.1"),
    "driver bug": TypeError("connect() got an unexpected keyword argument"),
}


def _connector(modules: Any, role: str, environ: dict[str, str], *args: Any, **kwargs: Any) -> Any:
    settings = modules.tidb.resolve_tidb(modules.tidb.TidbRole(role), environ=environ)
    return modules.client.pymysql_connector(settings, *args, **kwargs)


def _connect_log(
    connector: Any, provided: _FakePyMySQL | None, log: _Log, client: Any
) -> list[str]:
    with _patched(client, log.importer(provided)):
        log.step(connector)
    return log.log


def mysql_connect(modules: Any, root: Path) -> dict[str, Any]:
    """How ``pymysql_connector`` loads PyMySQL, what it passes to ``connect`` and its errors."""
    cases: dict[str, Any] = {}
    for name, (role, environ, limits, use_database) in MYSQL_CONNECTIONS.items():
        timeouts = None if limits is None else modules.client.Timeouts(**limits)
        connector = _connector(modules, role, environ, timeouts, use_database=use_database)
        pymysql = _FakePyMySQL()
        cases[name] = _connect_log(connector, pymysql, pymysql, modules.client)
    for name, failure in MYSQL_CONNECT_FAILURES.items():
        pymysql = _FakePyMySQL()
        pymysql.failures["connect"] = failure
        connector = _connector(modules, "reader", TIDB_BASE)
        log = _connect_log(connector, pymysql, pymysql, modules.client)
        # The connect arguments are those of "cloud reader": the call is shown without them.
        cases[f"fails: {name}"] = [
            "connect(...)" if line.startswith("connect(") else line for line in log
        ]
    connector = _connector(modules, "reader", TIDB_BASE)
    cases["PyMySQL missing"] = _connect_log(connector, None, _Log(), modules.client)
    return cases


# The client: transactions, pooling, batches and introspection over recording connections.


def _client_case(
    modules: Any,
    act: Callable[[_Log, Any], Any],
    results: list[list[tuple[Any, ...]]] | None = None,
    failures: dict[str, Exception] | None = None,
    short_by: int = 0,
    **options: Any,
) -> list[str]:
    """Run ``act(log, client)``; the client opens ``c1`` then ``c2``, which share ``results``."""
    log = _Log()
    log.failures.update(failures or {})
    shared = [] if results is None else results
    first = _FakeMySQL(log, "c1", shared, short_by)
    second = _FakeMySQL(log, "c2", shared, short_by)
    act(log, _mysql_client(modules, log, first, second, **options))
    return log.log


def _steps(*acts: Callable[[Any], Any]) -> Callable[[_Log, Any], None]:
    """Run each of ``acts`` on the client as one logged step."""

    def run(log: _Log, client: Any) -> None:
        for act in acts:
            log.step(partial(act, client))

    return run


def _nested(client: Any) -> list[int]:
    with client.transaction() as outer:
        counts = [outer.execute("SELECT 1")]
        with client.transaction() as inner:
            counts.append(inner.execute("SELECT 2"))
    return counts


def _fails_inside(client: Any) -> None:
    with client.transaction() as transaction:
        transaction.execute("INSERT INTO `t` VALUES (%s)", (1,))
        raise LookupError("raised by the caller")


def _in_one_transaction(client: Any) -> list[Any]:
    with client.transaction() as transaction:
        return [
            transaction.execute("INSERT INTO `t` VALUES (%s, %s)", [1, "a"]),
            transaction.query("SELECT `a` FROM `t` WHERE `b` = %s", ("x",)),
            transaction.insert_many("t", ("a", "b"), [(2, "b"), (3, None)]),
            transaction.insert_many("t", ("a",), []),
        ]


MYSQL_BATCH = [(index, f"v{index}") for index in range(5)]


def mysql_client_calls(modules: Any, root: Path) -> dict[str, Any]:
    """Every call the client makes on its connections, and what each operation returns."""
    gone = _DriverError(2006, MYSQL_SERVER_TEXT)
    denied = _DriverError(1142, MYSQL_SERVER_TEXT)

    def batch_sizes() -> list[str]:
        """``insert_batches`` with invalid batch sizes: refused before any connection."""
        log = _Log()
        client = _mysql_client(modules, log)
        for size in (0, 10_001, True, 2.0, None):
            log.step(partial(client.insert_batches, "events", ("id",), [(1,)], batch_size=size))
        return log.log

    def pool_sizes() -> list[str]:
        return [
            _outcome(partial(modules.client.MySQLClient, _FakeMySQL, pool_size=size))
            for size in (0, 1, 16, 17, True, 2.0)
        ]

    return {
        "query": _client_case(modules, _steps(lambda c: c.query("SELECT 1")), [[(1,)]]),
        "query with parameters": _client_case(
            modules,
            _steps(lambda c: c.query("SELECT `a` FROM `t` WHERE `b` = %s AND `c` = %s", ("x", 2))),
            [[("v", None), ("w", 1.5)]],
        ),
        "execute": _client_case(
            modules, _steps(lambda c: c.execute("CREATE TABLE `t` (`a` INT)")), [[]]
        ),
        "one transaction": _client_case(modules, _steps(_in_one_transaction), [[], [("z",)]]),
        "pooled connection reused": _client_case(
            modules,
            _steps(lambda c: c.query("SELECT 1"), lambda c: c.query("SELECT 2")),
            [[(1,)], [(2,)]],
        ),
        "broken idle connection replaced": _client_case(
            modules,
            _steps(lambda c: c.execute("SELECT 1"), lambda c: c.execute("SELECT 2")),
            failures={"c1.ping": gone},
        ),
        "pool keeps at most pool_size": _client_case(
            modules,
            _steps(_nested, lambda c: c.query("SELECT 3"), lambda c: c.close()),
            pool_size=1,
        ),
        "close then reconnect": _client_case(
            modules,
            _steps(
                lambda c: c.query("SELECT 1"),
                lambda c: c.close(),
                lambda c: c.close(),
                lambda c: c.query("SELECT 2"),
            ),
        ),
        "statement failure": _client_case(
            modules,
            _steps(
                lambda c: c.execute("INSERT INTO `t` VALUES (1)"), lambda c: c.query("SELECT 1")
            ),
            failures={"c1.execute": denied},
        ),
        "query failure": _client_case(
            modules,
            _steps(lambda c: c.query("SELECT 1")),
            failures={"c1.fetchall": ConnectionResetError("reset by 10.0.0.1")},
        ),
        "begin failure": _client_case(
            modules,
            _steps(lambda c: c.query("SELECT 1"), lambda c: c.query("SELECT 2")),
            failures={"c1.begin": _DriverError(2013, MYSQL_SERVER_TEXT)},
        ),
        "cursor failure": _client_case(
            modules,
            _steps(lambda c: c.query("SELECT 1")),
            failures={"c1.cursor": ssl.SSLError("bad record mac")},
        ),
        "commit failure": _client_case(
            modules,
            _steps(
                lambda c: c.execute("INSERT INTO `t` VALUES (1)"), lambda c: c.query("SELECT 1")
            ),
            failures={"c1.commit": _DriverError(8022, MYSQL_SERVER_TEXT)},
        ),
        "rollback failure": _client_case(
            modules,
            _steps(
                lambda c: c.execute("INSERT INTO `t` VALUES (1)"), lambda c: c.query("SELECT 1")
            ),
            failures={"c1.execute": _DriverError(1205, MYSQL_SERVER_TEXT), "c1.rollback": gone},
        ),
        "cursor close failure": _client_case(
            modules,
            _steps(lambda c: c.query("SELECT 1"), lambda c: c.query("SELECT 2")),
            [[(1,)], [(2,)]],
            failures={"c1.cursor.close": OSError("closed")},
        ),
        "connection close failure": _client_case(
            modules,
            _steps(lambda c: c.query("SELECT 1"), lambda c: c.close()),
            failures={"c1.close": OSError("closed")},
        ),
        "the caller's error rolls back": _client_case(modules, _steps(_fails_inside)),
        "read-only client": _client_case(
            modules,
            _steps(
                lambda c: c.execute("DELETE FROM `t`"),
                lambda c: c.query("SELECT 1 FOR UPDATE"),
                lambda c: c.insert_batches("t", ("a",), [(1,)]),
                lambda c: c.query("SELECT 1"),
                lambda c: c.execute("SHOW TABLES"),
                lambda c: c.read_only,
            ),
            [[(1,)]],
            read_only=True,
        ),
        "without the statement check": _client_case(
            modules,
            _steps(
                lambda c: c.without_statement_check().read_only,
                lambda c: c.without_statement_check().execute("DELETE FROM `t`"),
            ),
            read_only=True,
        ),
        "insert batches": _client_case(
            modules,
            _steps(
                lambda c: c.insert_batches("events", ("id", "label"), MYSQL_BATCH, batch_size=2)
            ),
        ),
        "insert batches, default size": _client_case(
            modules,
            _steps(lambda c: c.insert_batches("events", ["id", "label"], MYSQL_BATCH[:3])),
        ),
        "insert batches, short count": _client_case(
            modules,
            _steps(lambda c: c.insert_batches("events", ("id", "label"), MYSQL_BATCH)),
            short_by=1,
        ),
        "insert batches, server failure": _client_case(
            modules,
            _steps(lambda c: c.insert_batches("events", ("id", "label"), MYSQL_BATCH)),
            failures={"c1.executemany": _DriverError(1062, MYSQL_SERVER_TEXT)},
        ),
        "insert batches, no rows": _client_case(
            modules, _steps(lambda c: c.insert_batches("events", ("id",), []))
        ),
        "insert batches, invalid identifier": _client_case(
            modules,
            _steps(
                lambda c: c.insert_batches("bad name", ("id",), [(1,)]),
                lambda c: c.insert_batches("events", ("id", "a`b"), [(1, 2)]),
            ),
        ),
        "insert batches, invalid sizes": batch_sizes(),
        "invalid pool sizes": pool_sizes(),
        "server version": _client_case(
            modules,
            _steps(lambda c: c.server_version()),
            [[("8.0.11-TiDB-v8.5.3-serverless", "ignored")]],
        ),
        "tables": _client_case(
            modules,
            _steps(lambda c: c.tables(), lambda c: c.tables()),
            [
                [("t1", 10, 2048, 0), ("t2", None, None, None), (b"t3", Decimal("5"), "7", 1)],
                [],
            ],
        ),
        "tables, non-integer size": _client_case(
            modules, _steps(lambda c: c.tables()), [[("t1", 1.5, 0, 0)]]
        ),
        "table exists": _client_case(
            modules,
            _steps(
                lambda c: c.table_exists("t1"),
                lambda c: c.table_exists("t2"),
                lambda c: c.table_exists("t3"),
                lambda c: c.table_exists("bad name"),
                lambda c: c.table_exists("t4"),
            ),
            [[(1,)], [(0,)], [(Decimal("1"),)], [(2,)]],
        ),
        "columns": _client_case(
            modules,
            _steps(lambda c: c.columns("t1"), lambda c: c.columns("bad name")),
            [[("id", "INT"), ("Name", "VARCHAR(255)"), (b"raw", b"BLOB")]],
        ),
    }


# Publication: plans, the acceptance ledger and every publish outcome, over a writer and a
# reader connection.
MYSQL_PARQUET = "0123456789abcdef" * 4
MYSQL_SOURCES: dict[str, dict[str, Any]] = {
    "observations": {
        "dataset_id": "example-dataset.observations",
        "name": "observations",
        "columns": (
            ("indicator", "VARCHAR"),
            ("country_iso3", "VARCHAR"),
            ("year", "INTEGER"),
            ("value", "DOUBLE"),
            ("reference_date", "DATE"),
        ),
        "keys": ("indicator", "country_iso3", "year"),
        "catalog_sha256": "c" * 64,
        "parquet_sha256": MYSQL_PARQUET,
        "rows": (
            ("IND.A", "AAA", 2020, 228000000000.0, date(2020, 12, 31)),
            ("IND.A", "AAA", 2021, 0.1, date(2021, 12, 31)),
            ("IND.B", "BBB", 2020, None, date(2020, 12, 31)),
        ),
    },
    "measurements": {
        "dataset_id": "example_2.measurements-v1",
        "name": "measurements",
        "columns": (
            ("id", "BIGINT"),
            ("code", "varchar"),
            ("label", "VARCHAR"),
            ("small", "SMALLINT"),
            ("flag", "BOOLEAN"),
            ("amount", "DECIMAL(18, 3)"),
            ("ratio", "DOUBLE"),
            ("day", "DATE"),
            ("at", "TIMESTAMP"),
            ("doc", "JSON"),
            ("n", "INTEGER"),
        ),
        "keys": ("id", "code"),
        "catalog_sha256": "0" * 64,
        "parquet_sha256": "f" * 64,
        "rows": (
            (
                1,
                "a",
                "first",
                3,
                True,
                Decimal("1.500"),
                -0.0,
                date(2026, 1, 2),
                datetime(2026, 1, 2, 3, 4, 5, 6),
                '{"k": [1, 2]}',
                None,
            ),
            (
                2,
                "é",
                None,
                -32768,
                False,
                Decimal("-0.001"),
                1e-300,
                date(1970, 1, 1),
                datetime(1970, 1, 1),
                "null",
                2147483647,
            ),
        ),
    },
    "one column": {
        "dataset_id": "x",
        "name": "t",
        "columns": (("k", "INTEGER"),),
        "keys": ("k",),
        "catalog_sha256": "a" * 64,
        "parquet_sha256": "b" * 64,
        "rows": (),
    },
    "longest name": {
        "dataset_id": "a" * 128,
        "name": "n" * 47,
        "columns": (("k", "varchar"), ("v", "decimal(65,30)")),
        "keys": ("k",),
        "catalog_sha256": "1" * 64,
        "parquet_sha256": "2" * 64,
        "rows": (("\U0001f600", Decimal("1E+2")),),
    },
}
# How a server describes the published columns, and returns the measurements rows.
MYSQL_SERVER_COLUMNS: dict[str, list[tuple[Any, ...]]] = {
    "observations": [
        ("indicator", "varchar(255)"),
        ("country_iso3", "varchar(255)"),
        ("year", "int(11)"),
        ("value", "double"),
        ("reference_date", "date"),
    ],
    "measurements": [
        ("id", "bigint(20)"),
        ("code", "varchar(255)"),
        ("label", "text"),
        ("small", "smallint(6)"),
        ("flag", "tinyint(1)"),
        ("amount", "decimal(18,3)"),
        ("ratio", "double"),
        ("day", "date"),
        ("at", "datetime(6)"),
        ("doc", "json"),
        ("n", "int(11)"),
    ],
}
MYSQL_READ_BACK: list[tuple[Any, ...]] = [
    (
        2,
        "é",
        None,
        -32768,
        0,
        Decimal("-0.001"),
        1e-300,
        date(1970, 1, 1),
        datetime(1970, 1, 1),
        "null",
        2147483647,
    ),
    (
        1,
        "a",
        "first",
        3,
        1,
        Decimal("1.500"),
        -0.0,
        date(2026, 1, 2),
        datetime(2026, 1, 2, 3, 4, 5, 6),
        '{"k": [1, 2]}',
        None,
    ),
]
MYSQL_CLOCK = "2026-12-06T12:00:00+00:00"
MYSQL_ACCEPTED_AT = datetime(2026, 12, 6, 12, 0, 0, 123456)
MYSQL_PLAN_ERRORS: dict[str, dict[str, Any]] = {
    "duplicate keys": {"rows": (("A", "AAA", 1, 1.0, None), ("A", "AAA", 1, 2.0, None))},
    "NULL key": {"rows": (("A", None, 1, 1.0, None),)},
    "key too long": {"rows": (("X" * 1_021, "AAA", 1, 1.0, None),)},
    "key at the limit": {"rows": (("é" * 510, "AAA", 1, 1.0, None),)},
    "non-finite value": {"rows": (("A", "AAA", 1, float("inf"), None),)},
    "unsupported value": {"rows": (("A", "AAA", 1, 1.0, object()),)},
    "unsupported logical type": {
        "columns": (
            ("indicator", "VARCHAR"),
            ("country_iso3", "VARCHAR"),
            ("year", "INTEGER"),
            ("value", "GEOMETRY"),
            ("reference_date", "DATE"),
        )
    },
    "invalid table name": {"name": "Observations"},
    "invalid dataset": {"dataset_id": "-x"},
    "short pin": {"parquet_sha256": "0" * 63},
    "missing key column": {"keys": ("missing",)},
}


def _plan(modules: Any, source: str, **changes: Any) -> Any:
    publication = modules.publication
    arguments = {**MYSQL_SOURCES[source], **changes}
    return publication.PublicationPlan.build(publication.SourceTable(**arguments))


def _ledger(
    plan: Any, table: str, accepted_at: Any = MYSQL_ACCEPTED_AT, content: str | None = None
) -> tuple[Any, ...]:
    """A ledger row, as the server returns it, for ``plan`` published as ``table``."""
    source = plan.source
    return (
        source.dataset_id,
        source.parquet_sha256,
        source.catalog_sha256,
        plan.content_sha256 if content is None else content,
        table,
        len(source.rows),
        accepted_at,
    )


def _refused_ddl(modules: Any, changes: dict[str, Any]) -> Any:
    return _plan(modules, "observations", **changes).ddl("t")


def _plan_report(plan: Any) -> dict[str, Any]:
    return {
        "describe": plan.describe(),
        "table_name": [_outcome(partial(plan.table_name, attempt)) for attempt in range(-1, 12)],
        "expected_families": plan.expected_families(),
        "column_names": plan.source.column_names,
    }


def mysql_plans(modules: Any, root: Path) -> dict[str, Any]:
    """Each plan: names, DDL, families, content hash; refused sources; the module constants."""
    publication = modules.publication
    cases: dict[str, Any] = {name: _plan_report(_plan(modules, name)) for name in MYSQL_SOURCES}
    cases["refused sources"] = {
        name: _outcome(partial(_refused_ddl, modules, changes))
        for name, changes in MYSQL_PLAN_ERRORS.items()
    }
    cases["module"] = {
        "LEDGER": publication.LEDGER,
        "MAX_ATTEMPTS": publication.MAX_ATTEMPTS,
        "LEDGER_DDL": publication.LEDGER_DDL,
        "__all__": list(publication.__all__),
    }
    return cases


_TRANSACTION_CALLS = ("connect", "begin", "cursor", "fetchall", "cursor.close", "commit", "ping")


def _statements(log: list[str]) -> list[str]:
    """``log`` without the calls every transaction makes (the client cases show those)."""
    return [
        line
        for line in log
        if line.split("(", 1)[0].split(".", 1)[-1] not in _TRANSACTION_CALLS
        or line.startswith(("returned ", "raised "))
    ]


def _publish_log(
    modules: Any,
    source: str,
    writer: list[list[tuple[Any, ...]]],
    reader: list[list[tuple[Any, ...]]],
    *,
    short_by: int = 0,
    batch_size: int = 2,
) -> list[str]:
    """Publish ``source`` with scripted results for the writer and the reader connection."""
    log = _Log()
    publication = modules.publication
    sink = publication.MySQLSink(
        _mysql_client(modules, log, _FakeMySQL(log, "writer", writer, short_by))
    )
    verifier = publication.MySQLVerifier(
        _mysql_client(modules, log, _FakeMySQL(log, "reader", reader), read_only=True)
    )
    plan = _plan(modules, source)
    log.step(
        lambda: publication.publish(
            plan, sink, verifier, batch_size=batch_size, clock=lambda: MYSQL_CLOCK
        ).describe()
    )
    return _statements(log.log)


def _accepted_log(modules: Any, results: list[list[tuple[Any, ...]]], *, reader: bool) -> list[str]:
    """``accepted`` on the sink (writer) or the verifier (reader) for the observations pins."""
    log = _Log()
    publication = modules.publication
    connection = _FakeMySQL(log, "reader" if reader else "writer", results)
    client = _mysql_client(modules, log, connection, read_only=reader)
    adapter = publication.MySQLVerifier(client) if reader else publication.MySQLSink(client)
    log.step(partial(adapter.accepted, "example-dataset.observations", MYSQL_PARQUET))
    return _statements(log.log)


def _never() -> Any:
    raise AssertionError("no connection is opened")


def mysql_publish(modules: Any, root: Path) -> dict[str, Any]:
    """The statements and parameters of every publish outcome, and the receipt it returns."""
    publication = modules.publication
    client = modules.client
    observations = _plan(modules, "observations")
    measurements = _plan(modules, "measurements")
    first, second = observations.table_name(), observations.table_name(2)
    accepted = _ledger(observations, first)
    rows: list[tuple[Any, ...]] = list(reversed(MYSQL_SOURCES["observations"]["rows"]))
    columns = MYSQL_SERVER_COLUMNS["observations"]
    present: list[tuple[Any, ...]] = [(1,)]
    absent: list[tuple[Any, ...]] = [(0,)]
    fresh = [[], absent, absent, [], []]
    return {
        "published": _publish_log(
            modules, "observations", fresh, [columns, rows, present, [accepted]]
        ),
        "published, every type": _publish_log(
            modules,
            "measurements",
            [[], absent, absent, [], []],
            [
                MYSQL_SERVER_COLUMNS["measurements"],
                MYSQL_READ_BACK,
                present,
                [_ledger(measurements, measurements.table_name())],
            ],
            batch_size=1_000,
        ),
        "reused": _publish_log(modules, "observations", [[], present, [accepted]], [columns, rows]),
        "ledger records other content": _publish_log(
            modules,
            "observations",
            [[], present, [_ledger(observations, first, content="e" * 64)]],
            [],
        ),
        "recovered": _publish_log(
            modules,
            "observations",
            [[], absent, present, []],
            [columns, rows, columns, rows, present, [accepted]],
        ),
        "orphan, then published under a new name": _publish_log(
            modules,
            "observations",
            [[], absent, present, absent, [], []],
            [columns, rows[:1], columns, rows, present, [_ledger(observations, second)]],
        ),
        "every attempt holds an incomplete table": _publish_log(
            modules,
            "observations",
            [[], absent, *[present] * 9],
            [[("x", "int(11)")]] * 9,
        ),
        "schema differs after loading": _publish_log(
            modules,
            "observations",
            [[], absent, absent, [], []],
            [[*columns[:2], ("year", "text"), *columns[3:]]],
        ),
        "row count differs after loading": _publish_log(
            modules, "observations", [[], absent, absent, [], []], [columns, rows[1:]]
        ),
        "content differs after loading": _publish_log(
            modules,
            "observations",
            [[], absent, absent, [], []],
            [columns, [(*rows[0][:3], 0.0, rows[0][4]), *rows[1:]]],
        ),
        "acceptance not visible to the reader": _publish_log(
            modules, "observations", [[], absent, absent, [], []], [columns, rows, absent]
        ),
        "reader sees another table accepted": _publish_log(
            modules,
            "observations",
            [[], absent, absent, [], []],
            [columns, rows, present, [_ledger(observations, second)]],
        ),
        "short batch": _publish_log(
            modules, "observations", [[], absent, absent, []], [], short_by=1
        ),
        "accepted, as a datetime": _accepted_log(modules, [present, [accepted]], reader=False),
        "accepted, as text": _accepted_log(
            modules,
            [present, [_ledger(observations, first, accepted_at="2026-12-06 12:00:00")]],
            reader=True,
        ),
        "accepted, no ledger": _accepted_log(modules, [absent], reader=False),
        "accepted, no entry": _accepted_log(modules, [present, []], reader=True),
        "client kinds": [
            _outcome(lambda: publication.MySQLSink(client.MySQLClient(_never, read_only=True))),
            _outcome(lambda: publication.MySQLVerifier(client.MySQLClient(_never))),
            _outcome(lambda: publication.MySQLSink(client.MySQLClient(_never))),
            _outcome(lambda: publication.MySQLVerifier(client.MySQLClient(_never, read_only=True))),
        ],
    }


# Parquet: rows read in contract column order from files written with pyarrow.


def parquet_rows(modules: Any, root: Path) -> dict[str, Any]:
    """``read_parquet_rows`` on small files: every value type, and every refusal."""
    pa: Any = importlib.import_module("pyarrow")
    pq: Any = importlib.import_module("pyarrow.parquet")
    read = modules.parquet.read_parquet_rows

    def written(name: str, columns: dict[str, Any]) -> Path:
        path = root / f"{name}.parquet"
        pq.write_table(pa.table(columns), path)
        return path

    every = {
        "text": pa.array(["a", "é", None], type=pa.string()),
        "large_text": pa.array(["x", "", "y"], type=pa.large_string()),
        "int8": pa.array([-128, 0, 127], type=pa.int8()),
        "int32": pa.array([2020, None, -1], type=pa.int32()),
        "int64": pa.array([2**62, 0, -(2**63)], type=pa.int64()),
        "uint64": pa.array([2**64 - 1, 0, 1], type=pa.uint64()),
        "float32": pa.array([1.5, 0.1, None], type=pa.float32()),
        "float64": pa.array([0.1, -0.0, 1e300], type=pa.float64()),
        "flag": pa.array([True, False, None], type=pa.bool_()),
        "day": pa.array([date(2020, 1, 1), date(1970, 1, 1), None], type=pa.date32()),
        "at": pa.array(
            [datetime(2026, 1, 2, 3, 4, 5, 6), None, datetime(1970, 1, 1)], type=pa.timestamp("us")
        ),
        "amount": pa.array([Decimal("1.500"), Decimal("-0.001"), None], type=pa.decimal128(18, 3)),
        "blob": pa.array([b"\x00\x01", b"", None], type=pa.binary()),
        "doc": pa.array(['{"k": [1, 2]}', "null", None], type=pa.string()),
    }
    path = written("every-type", every)
    contract = [(name, "VARCHAR") for name in every]
    swapped = [contract[1], contract[0], *contract[2:]]
    empty = written("empty", {"a": pa.array([], type=pa.int64()), "b": pa.array([], pa.string())})
    cases: dict[str, Any] = {
        "every type": [_outcome(partial(read, path, contract, 3))],
        "contract as a tuple of tuples": [_outcome(partial(read, path, tuple(contract), 3))],
        "row count differs": [
            _outcome(partial(read, path, contract, 2)),
            _outcome(partial(read, path, contract, 4)),
        ],
        "columns differ": [
            _outcome(partial(read, path, swapped, 3)),
            _outcome(partial(read, path, contract[:-1], 3)),
            _outcome(partial(read, path, [*contract, ("extra", "VARCHAR")], 3)),
            _outcome(partial(read, path, [("Text", "VARCHAR"), *contract[1:]], 3)),
            _outcome(partial(read, path, [], 3)),
        ],
        "columns are checked before the row count": [_outcome(partial(read, path, swapped, 9))],
        "empty": [
            _outcome(partial(read, empty, [("a", "BIGINT"), ("b", "VARCHAR")], 0)),
            _outcome(partial(read, empty, [("a", "BIGINT"), ("b", "VARCHAR")], 1)),
        ],
    }
    for name, values, kind in (
        ("nan", [1.0, float("nan")], pa.float64()),
        ("inf", [float("inf")], pa.float64()),
        ("-inf", [None, float("-inf")], pa.float64()),
        ("float32 nan", [float("nan")], pa.float32()),
    ):
        bad = written(name, {"k": pa.array(range(len(values))), "v": pa.array(values, type=kind)})
        cases[f"non-finite: {name}"] = [
            _outcome(partial(read, bad, [("k", "BIGINT"), ("v", "DOUBLE")], len(values))),
            _outcome(partial(read, bad, [("k", "BIGINT"), ("v", "DOUBLE")], len(values) + 1)),
        ]
    for name, provided in (("pyarrow loaded on first use", pq), ("pyarrow missing", None)):
        log = _Log()
        with _patched(modules.parquet, log.importer(provided)):
            log.step(partial(read, empty, [("a", "BIGINT"), ("b", "VARCHAR")], 0))
        cases[name] = log.log
    return cases


MYSQL_SCENARIOS: dict[str, Callable[[Any, Path], dict[str, Any]]] = {
    "types": mysql_types,
    "helpers": mysql_helpers,
    "connect": mysql_connect,
    "client": mysql_client_calls,
    "plans": mysql_plans,
    "publish": mysql_publish,
    "parquet": parquet_rows,
}


# Frozen from the lab: MYSQL_SCENARIOS at SOURCE_COMMIT, with the statements below by name.
MYSQL_LEDGER_DDL = (
    "CREATE TABLE IF NOT EXISTS `dpl_publications` (\n"
    "  `dataset_id` VARCHAR(128) NOT NULL,\n"
    "  `parquet_sha256` CHAR(64) NOT NULL,\n"
    "  `catalog_sha256` CHAR(64) NOT NULL,\n"
    "  `content_sha256` CHAR(64) NOT NULL,\n"
    "  `table_name` VARCHAR(64) NOT NULL,\n"
    "  `row_count` BIGINT NOT NULL,\n"
    "  `accepted_at` DATETIME(6) NOT NULL,\n"
    "  PRIMARY KEY (`dataset_id`, `parquet_sha256`),\n"
    "  UNIQUE KEY `uk_table_name` (`table_name`)\n"
    ")"
)
MYSQL_LEDGER_SELECT = (
    "SELECT `dataset_id`, `parquet_sha256`, `catalog_sha256`, `content_sha256`, "
    "`table_name`, `row_count`, `accepted_at` FROM `dpl_publications` WHERE `dataset_id` = "
    "%s AND `parquet_sha256` = %s"
)
MYSQL_LEDGER_INSERT = (
    "INSERT INTO `dpl_publications` (`dataset_id`, `parquet_sha256`, `catalog_sha256`, "
    "`content_sha256`, `table_name`, `row_count`, `accepted_at`) VALUES (%s, %s, %s, %s, "
    "%s, %s, %s)"
)
MYSQL_TABLE_EXISTS = (
    "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND "
    "TABLE_NAME = %s"
)
MYSQL_COLUMNS = (
    "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = "
    "DATABASE() AND TABLE_NAME = %s ORDER BY ORDINAL_POSITION"
)
MYSQL_TABLES = (
    "SELECT TABLE_NAME, TABLE_ROWS, DATA_LENGTH, INDEX_LENGTH FROM "
    "information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE "
    "TABLE'"
)
MYSQL_OBSERVATIONS_DDL = (
    "CREATE TABLE `observations__0123456789ab` (\n"
    "  `indicator` VARCHAR(255) NOT NULL,\n"
    "  `country_iso3` VARCHAR(255) NOT NULL,\n"
    "  `year` INT NOT NULL,\n"
    "  `value` DOUBLE,\n"
    "  `reference_date` DATE,\n"
    "  PRIMARY KEY (`indicator`, `country_iso3`, `year`)\n"
    ")"
)
MYSQL_OBSERVATIONS_INSERT = (
    "INSERT INTO `observations__0123456789ab` (`indicator`, `country_iso3`, `year`, "
    "`value`, `reference_date`) VALUES (%s, %s, %s, %s, %s)"
)
MYSQL_OBSERVATIONS_SELECT = (
    "SELECT `indicator`, `country_iso3`, `year`, `value`, `reference_date` FROM "
    "`observations__0123456789ab`"
)

MYSQL_FROZEN: dict[str, dict[str, Any]] = {
    "types": {
        "mysql_type": {
            "VARCHAR": "returned 'TEXT'",
            "varchar": "returned 'TEXT'",
            " Varchar ": "returned 'TEXT'",
            "SMALLINT": "returned 'SMALLINT'",
            "INTEGER": "returned 'INT'",
            "integer": "returned 'INT'",
            "BIGINT": "returned 'BIGINT'",
            "DOUBLE": "returned 'DOUBLE'",
            "DATE": "returned 'DATE'",
            "BOOLEAN": "returned 'BOOLEAN'",
            "TIMESTAMP": "returned 'DATETIME(6)'",
            "JSON": "returned 'JSON'",
            "DECIMAL(18, 3)": "returned 'DECIMAL(18,3)'",
            "decimal(18,3)": "returned 'DECIMAL(18,3)'",
            "DECIMAL(18,  3)": "returned 'DECIMAL(18,3)'",
            "DECIMAL(65,30)": "returned 'DECIMAL(65,30)'",
            "DECIMAL(65,0)": "returned 'DECIMAL(65,0)'",
            "DECIMAL(1,1)": "returned 'DECIMAL(1,1)'",
            "DECIMAL(01,0)": "returned 'DECIMAL(01,0)'",
            "DECIMAL(66,2)": (
                "raised ValueError: No MySQL mapping for logical type 'DECIMAL(66,2)'."
            ),
            "DECIMAL(0,0)": "raised ValueError: No MySQL mapping for logical type 'DECIMAL(0,0)'.",
            "DECIMAL(10,11)": (
                "raised ValueError: No MySQL mapping for logical type 'DECIMAL(10,11)'."
            ),
            "DECIMAL(100,2)": (
                "raised ValueError: No MySQL mapping for logical type 'DECIMAL(100,2)'."
            ),
            "DECIMAL(5)": "raised ValueError: No MySQL mapping for logical type 'DECIMAL(5)'.",
            "DECIMAL": "raised ValueError: No MySQL mapping for logical type 'DECIMAL'.",
            "INT": "raised ValueError: No MySQL mapping for logical type 'INT'.",
            "FLOAT": "raised ValueError: No MySQL mapping for logical type 'FLOAT'.",
            "TEXT": "raised ValueError: No MySQL mapping for logical type 'TEXT'.",
            "DATETIME": "raised ValueError: No MySQL mapping for logical type 'DATETIME'.",
            "GEOMETRY": "raised ValueError: No MySQL mapping for logical type 'GEOMETRY'.",
            "VECTOR(8)": "raised ValueError: No MySQL mapping for logical type 'VECTOR(8)'.",
            "": "raised ValueError: No MySQL mapping for logical type ''.",
        },
        "mysql_type, key column": {
            "VARCHAR": "returned 'VARCHAR(255)'",
            "varchar": "returned 'VARCHAR(255)'",
            " Varchar ": "returned 'VARCHAR(255)'",
            "SMALLINT": "returned 'SMALLINT'",
            "INTEGER": "returned 'INT'",
            "integer": "returned 'INT'",
            "BIGINT": "returned 'BIGINT'",
            "DOUBLE": "returned 'DOUBLE'",
            "DATE": "returned 'DATE'",
            "BOOLEAN": "returned 'BOOLEAN'",
            "TIMESTAMP": "returned 'DATETIME(6)'",
            "JSON": "returned 'JSON'",
            "DECIMAL(18, 3)": "returned 'DECIMAL(18,3)'",
            "decimal(18,3)": "returned 'DECIMAL(18,3)'",
            "DECIMAL(18,  3)": "returned 'DECIMAL(18,3)'",
            "DECIMAL(65,30)": "returned 'DECIMAL(65,30)'",
            "DECIMAL(65,0)": "returned 'DECIMAL(65,0)'",
            "DECIMAL(1,1)": "returned 'DECIMAL(1,1)'",
            "DECIMAL(01,0)": "returned 'DECIMAL(01,0)'",
            "DECIMAL(66,2)": (
                "raised ValueError: No MySQL mapping for logical type 'DECIMAL(66,2)'."
            ),
            "DECIMAL(0,0)": "raised ValueError: No MySQL mapping for logical type 'DECIMAL(0,0)'.",
            "DECIMAL(10,11)": (
                "raised ValueError: No MySQL mapping for logical type 'DECIMAL(10,11)'."
            ),
            "DECIMAL(100,2)": (
                "raised ValueError: No MySQL mapping for logical type 'DECIMAL(100,2)'."
            ),
            "DECIMAL(5)": "raised ValueError: No MySQL mapping for logical type 'DECIMAL(5)'.",
            "DECIMAL": "raised ValueError: No MySQL mapping for logical type 'DECIMAL'.",
            "INT": "raised ValueError: No MySQL mapping for logical type 'INT'.",
            "FLOAT": "raised ValueError: No MySQL mapping for logical type 'FLOAT'.",
            "TEXT": "raised ValueError: No MySQL mapping for logical type 'TEXT'.",
            "DATETIME": "raised ValueError: No MySQL mapping for logical type 'DATETIME'.",
            "GEOMETRY": "raised ValueError: No MySQL mapping for logical type 'GEOMETRY'.",
            "VECTOR(8)": "raised ValueError: No MySQL mapping for logical type 'VECTOR(8)'.",
            "": "raised ValueError: No MySQL mapping for logical type ''.",
        },
        "family": {
            "int(11)": "int",
            "INT": "int",
            "int unsigned": "int",
            "tinyint(1)": "bool",
            "TINYINT(1)": "bool",
            "tinyint(4)": "int",
            "tinyint(1) unsigned": "int",
            "boolean": "bool",
            "bool": "bool",
            " BOOLEAN ": "bool",
            "varchar(255)": "text",
            "VARCHAR(255)": "text",
            "char(64)": "text",
            "text": "text",
            "tinytext": "text",
            "mediumtext": "text",
            "longtext": "text",
            "smallint(6)": "int",
            "mediumint(9)": "int",
            "bigint(20) unsigned": "int",
            "integer": "int",
            "double": "float",
            "double(10,2)": "float",
            "float": "float",
            "real": "float",
            "decimal(18,3)": "decimal",
            "date": "date",
            "datetime(6)": "datetime",
            "timestamp": "datetime",
            "json": "json",
            "vector(8)": "vector",
            "blob": "other",
            "time": "other",
            "year(4)": "other",
            "enum('a','b')": "other",
            "": "other",
        },
        "key_varchar": {"KEY_VARCHAR": 255},
    },
    "helpers": {
        "quote_identifier": {
            "observations__0123456789ab": "returned '`observations__0123456789ab`'",
            "observations__0123456789ab_r9": "returned '`observations__0123456789ab_r9`'",
            "a": "returned '`a`'",
            "_x": "returned '`_x`'",
            "A1_b2": "returned '`A1_b2`'",
            "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx": (
                "returned '`xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx`'"
            ),
            "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx": (
                "raised ValueError: Invalid SQL identifier."
            ),
            "": "raised ValueError: Invalid SQL identifier.",
            "1abc": "raised ValueError: Invalid SQL identifier.",
            "a`b": "raised ValueError: Invalid SQL identifier.",
            "a b": "raised ValueError: Invalid SQL identifier.",
            "a-b": "raised ValueError: Invalid SQL identifier.",
            "a.b": "raised ValueError: Invalid SQL identifier.",
            "t; DROP": "raised ValueError: Invalid SQL identifier.",
            "na\xefve": "raised ValueError: Invalid SQL identifier.",
            "a\n": "raised ValueError: Invalid SQL identifier.",
        },
        "is_read_only_statement": {
            "SELECT 1": True,
            "select 1": True,
            "SELECT 1;": True,
            "SELECT 1 ;  ": True,
            "SELECT 1;;": False,
            "  /* note */ select * from t where a = %s;": True,
            ("/* a */ -- b\n# c\nSELECT 1"): True,
            ("-- comment\nSHOW TABLES"): True,
            "SHOW CREATE TABLE t": True,
            "SHOW TABLES; DROP TABLE t": False,
            "WITH x AS (SELECT 1) SELECT * FROM x": True,
            "WITH x AS (SELECT 1) DELETE FROM t": False,
            "WITH x AS (SELECT 1) SELECT * FROM x FOR UPDATE": False,
            "EXPLAIN SELECT * FROM t": True,
            "EXPLAIN": True,
            "EXPLAIN DELETE FROM t": False,
            "EXPLAIN FORMAT=JSON SELECT 1": True,
            "EXPLAIN ANALYZE SELECT * FROM t": True,
            "explain analyze select 1": True,
            "EXPLAIN ANALYZE": False,
            "EXPLAIN ANALYZE DELETE FROM t": False,
            "EXPLAIN ANALYZE SELECT 1 FOR UPDATE": False,
            "EXPLAIN ANALYZE EXPLAIN ANALYZE SELECT 1": True,
            "DESCRIBE t": True,
            "DESC t": True,
            "INSERT INTO t VALUES (1)": False,
            "UPDATE t SET a = 1": False,
            "REPLACE INTO t VALUES (1)": False,
            "SELECT 1; DROP TABLE t": False,
            "SELECT * FROM t FOR UPDATE": False,
            "SELECT * FROM t FOR SHARE": False,
            "SELECT * FROM t LOCK IN SHARE MODE": False,
            "SELECT * INTO OUTFILE '/tmp/x' FROM t": False,
            "SELECT * INTO DUMPFILE '/tmp/x' FROM t": False,
            "SELECT 'insert' AS x": False,
            "SELECT `update` FROM t": False,
            "SELECT * FROM t WHERE a = ';'": False,
            "SELECT GET_LOCK('a', 1)": True,
            "SET SESSION x = 1": False,
            "CALL p()": False,
            "LOAD DATA INFILE 'x' INTO TABLE t": False,
            "HANDLER t OPEN": False,
            "TABLE t": False,
            "VALUES ROW(1)": False,
            "(SELECT 1)": False,
            ("SELECT\n1"): True,
            "/* only a comment */": False,
            "": False,
            "  ": False,
        },
        "sanitise codes": {
            1040: "MySQLError: query failed: too many connections (MySQL error 1040).",
            1044: "MySQLError: query failed: access denied to the database (MySQL error 1044).",
            1045: (
                "MySQLError: query failed: access denied (check the user name and password) "
                "(MySQL error 1045)."
            ),
            1049: "MySQLError: query failed: unknown database (MySQL error 1049).",
            1050: "MySQLError: query failed: table already exists (MySQL error 1050).",
            1054: "MySQLError: query failed: unknown column (MySQL error 1054).",
            1062: "MySQLError: query failed: duplicate key (MySQL error 1062).",
            1064: "MySQLError: query failed: SQL syntax error (MySQL error 1064).",
            1105: (
                "MySQLError: query failed: the server reported an internal error (MySQL "
                "error 1105)."
            ),
            1142: (
                "MySQLError: query failed: permission denied for this statement (MySQL error 1142)."
            ),
            1143: "MySQLError: query failed: permission denied for a column (MySQL error 1143).",
            1146: "MySQLError: query failed: table does not exist (MySQL error 1146).",
            1205: "MySQLError: query failed: lock wait timeout (MySQL error 1205).",
            1213: (
                "MySQLError: query failed: deadlock; the transaction was rolled back (MySQL "
                "error 1213)."
            ),
            1227: (
                "MySQLError: query failed: a privilege the identity lacks is required (MySQL "
                "error 1227)."
            ),
            1290: (
                "MySQLError: query failed: the server refuses this statement in its current "
                "mode (MySQL error 1290)."
            ),
            1366: "MySQLError: query failed: a value does not fit its column (MySQL error 1366).",
            1406: (
                "MySQLError: query failed: a value is too long for its column (MySQL error 1406)."
            ),
            1451: "MySQLError: query failed: a foreign key prevents the change (MySQL error 1451).",
            2003: "MySQLError: query failed: cannot connect to the server (MySQL error 2003).",
            2005: "MySQLError: query failed: unknown server host (MySQL error 2005).",
            2006: "MySQLError: query failed: the server connection was lost (MySQL error 2006).",
            2013: (
                "MySQLError: query failed: the server connection was lost during a query "
                "(MySQL error 2013)."
            ),
            3024: (
                "MySQLError: query failed: the statement exceeded max_execution_time (MySQL "
                "error 3024)."
            ),
            8004: "MySQLError: query failed: the transaction is too large (MySQL error 8004).",
            8022: (
                "MySQLError: query failed: the transaction commit failed and was rolled back "
                "(MySQL error 8022)."
            ),
            8028: (
                "MySQLError: query failed: the table schema changed during the transaction "
                "(MySQL error 8028)."
            ),
            9007: (
                "MySQLError: query failed: a write conflict; retry the transaction (MySQL "
                "error 9007)."
            ),
            0: "MySQLError: query failed: the server rejected the request (MySQL error 0).",
            1: "MySQLError: query failed: the server rejected the request (MySQL error 1).",
            -1: "MySQLError: query failed: the server rejected the request (MySQL error -1).",
            1048: "MySQLError: query failed: the server rejected the request (MySQL error 1048).",
            2002: "MySQLError: query failed: the server rejected the request (MySQL error 2002).",
            99999: "MySQLError: query failed: the server rejected the request (MySQL error 99999).",
        },
        "sanitise other errors": {
            "no code": "MySQLError: connect failed: unexpected _DriverError.",
            "no arguments": "MySQLError: connect failed: unexpected _DriverError.",
            "code as text": "MySQLError: connect failed: unexpected _DriverError.",
            "code True": (
                "MySQLError: connect failed: the server rejected the request (MySQL error True)."
            ),
            "ssl error": (
                "MySQLError: connect failed: TLS negotiation or certificate verification failed."
            ),
            "ssl error with a number": (
                "MySQLError: connect failed: the server rejected the request (MySQL error 1)."
            ),
            "certificate": (
                "MySQLError: connect failed: TLS negotiation or certificate verification failed."
            ),
            "timeout": "MySQLError: connect failed: timed out.",
            "connection reset": "MySQLError: connect failed: a network error occurred.",
            "connection refused with errno": (
                "MySQLError: connect failed: the server rejected the request (MySQL error 111)."
            ),
            "os error": "MySQLError: connect failed: a network error occurred.",
            "value error": "MySQLError: connect failed: unexpected ValueError.",
            "key error": "MySQLError: connect failed: unexpected KeyError.",
            "runtime error": "MySQLError: connect failed: unexpected RuntimeError.",
        },
        "sanitise passes a MySQLError through": [True],
        "errors": [
            [
                "MySQLError",
                "query failed: a category (MySQL error 1205).",
                "query",
                "a category",
                1205,
            ],
            ["connect failed: timed out.", None],
            [
                "ReadOnlyViolation",
                True,
                True,
                "read-only statement check failed: the statement could write.",
                "read-only statement check",
                "the statement could write",
                None,
            ],
        ],
        "as_int": [
            ["0", None, "returned 0"],
            ["12", None, "returned 12"],
            ["-3", None, "returned -3"],
            ["1180591620717411303424", None, "returned 1180591620717411303424"],
            ["Decimal('12')", None, "returned 12"],
            ["Decimal('12.000')", None, "returned 12"],
            ["Decimal('-0')", None, "returned 0"],
            [
                "Decimal('1.5')",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            ["'42'", None, "returned 42"],
            ["'-7'", None, "returned -7"],
            ["'007'", None, "returned 7"],
            ["'--7'", None, "raised ValueError: invalid literal for int() with base 10: '--7'"],
            [
                "' 7'",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "'1.0'",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "'x'",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "''",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "True",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "False",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "1.0",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "1.5",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "None",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            ["None", 0, "returned 0"],
            ["None", 5, "returned 5"],
            ["7", 5, "returned 7"],
            [
                "''",
                5,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
            [
                "b'1'",
                None,
                (
                    "raised MySQLError: result failed: the server returned a non-integer "
                    "where one was expected."
                ),
            ],
        ],
        "timeouts": [
            [
                {},
                (
                    "returned Timeouts(connect_seconds=10, read_seconds=120, "
                    "write_seconds=120, statement_ms=60000, lock_wait_seconds=20)"
                ),
                "returned 'SET SESSION max_execution_time = 60000, innodb_lock_wait_timeout = 20'",
            ],
            [
                {"statement_ms": 5000, "lock_wait_seconds": 7},
                (
                    "returned Timeouts(connect_seconds=10, read_seconds=120, "
                    "write_seconds=120, statement_ms=5000, lock_wait_seconds=7)"
                ),
                "returned 'SET SESSION max_execution_time = 5000, innodb_lock_wait_timeout = 7'",
            ],
            [
                {
                    "connect_seconds": 1,
                    "read_seconds": 2,
                    "write_seconds": 3,
                    "statement_ms": 86400000,
                    "lock_wait_seconds": 1,
                },
                (
                    "returned Timeouts(connect_seconds=1, read_seconds=2, write_seconds=3, "
                    "statement_ms=86400000, lock_wait_seconds=1)"
                ),
                (
                    "returned 'SET SESSION max_execution_time = 86400000, "
                    "innodb_lock_wait_timeout = 1'"
                ),
            ],
            [
                {"connect_seconds": 0},
                "raised ValueError: Timeouts must be positive integers.",
                "raised ValueError: Timeouts must be positive integers.",
            ],
            [
                {"read_seconds": -1},
                "raised ValueError: Timeouts must be positive integers.",
                "raised ValueError: Timeouts must be positive integers.",
            ],
            [
                {"write_seconds": 86400001},
                "raised ValueError: Timeouts must be positive integers.",
                "raised ValueError: Timeouts must be positive integers.",
            ],
            [
                {"statement_ms": True},
                "raised ValueError: Timeouts must be positive integers.",
                "raised ValueError: Timeouts must be positive integers.",
            ],
            [
                {"lock_wait_seconds": 1.5},
                "raised ValueError: Timeouts must be positive integers.",
                "raised ValueError: Timeouts must be positive integers.",
            ],
            [
                {"connect_seconds": "10"},
                "raised ValueError: Timeouts must be positive integers.",
                "raised ValueError: Timeouts must be positive integers.",
            ],
        ],
    },
    "connect": {
        "cloud reader": [
            "import_module('pymysql')",
            (
                "connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                "port=4000, user='Ab12Cd34Ef56Gh7.dpl_reader', "
                "password='ReaderSecretValue3', database='example_db', "
                "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                "maximum_version=MAXIMUM_SUPPORTED, check_hostname=True, "
                "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                "write_timeout=120, autocommit=False, charset='utf8mb4', init_command='SET "
                "SESSION max_execution_time = 60000, innodb_lock_wait_timeout = 20', "
                "program_name='data-platform-lab')"
            ),
            "returned <_FakeMySQL>",
        ],
        "cloud writer, own timeouts": [
            "import_module('pymysql')",
            (
                "connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                "port=4000, user='Ab12Cd34Ef56Gh7.dpl_writer', "
                "password='WriterSecretValue2', database='example_db', "
                "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                "maximum_version=MAXIMUM_SUPPORTED, check_hostname=True, "
                "verify_mode=CERT_REQUIRED), connect_timeout=3, read_timeout=30, "
                "write_timeout=40, autocommit=False, charset='utf8mb4', init_command='SET "
                "SESSION max_execution_time = 5000, innodb_lock_wait_timeout = 7', "
                "program_name='data-platform-lab')"
            ),
            "returned <_FakeMySQL>",
        ],
        "administrator without a database": [
            "import_module('pymysql')",
            (
                "connect(host='gateway01.example-region-1.prod.aws.tidbcloud.com', "
                "port=4000, user='Ab12Cd34Ef56Gh7.root', password='AdminSecretValue1', "
                "database=None, ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, "
                "minimum_version=TLSv1_2, maximum_version=MAXIMUM_SUPPORTED, "
                "check_hostname=True, verify_mode=CERT_REQUIRED), connect_timeout=10, "
                "read_timeout=120, write_timeout=120, autocommit=False, charset='utf8mb4', "
                "init_command='SET SESSION max_execution_time = 60000, "
                "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
            ),
            "returned <_FakeMySQL>",
        ],
        "other host": [
            "import_module('pymysql')",
            (
                "connect(host='db.example.org', port=3306, user='reader', "
                "password='ReaderSecretValue3', database='example_db', "
                "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                "maximum_version=MAXIMUM_SUPPORTED, check_hostname=True, "
                "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                "write_timeout=120, autocommit=False, charset='utf8mb4', init_command='SET "
                "SESSION max_execution_time = 60000, innodb_lock_wait_timeout = 20', "
                "program_name='data-platform-lab')"
            ),
            "returned <_FakeMySQL>",
        ],
        "loopback without TLS": [
            "import_module('pymysql')",
            (
                "connect(host='127.0.0.1', port=4001, user='reader', "
                "password='ReaderSecretValue3', database='example_db', ssl=None, "
                "connect_timeout=10, read_timeout=120, write_timeout=120, autocommit=False, "
                "charset='utf8mb4', init_command='SET SESSION max_execution_time = 60000, "
                "innodb_lock_wait_timeout = 20', program_name='data-platform-lab')"
            ),
            "returned <_FakeMySQL>",
        ],
        "loopback, TLS without host-name verification": [
            "import_module('pymysql')",
            (
                "connect(host='localhost', port=4000, user='w', "
                "password='WriterSecretValue2', database=None, "
                "ssl=SSLContext(protocol=PROTOCOL_TLS_CLIENT, minimum_version=TLSv1_2, "
                "maximum_version=MAXIMUM_SUPPORTED, check_hostname=False, "
                "verify_mode=CERT_REQUIRED), connect_timeout=10, read_timeout=120, "
                "write_timeout=120, autocommit=False, charset='utf8mb4', init_command='SET "
                "SESSION max_execution_time = 60000, innodb_lock_wait_timeout = 20', "
                "program_name='data-platform-lab')"
            ),
            "returned <_FakeMySQL>",
        ],
        "fails: access denied": [
            "import_module('pymysql')",
            "connect(...)",
            (
                "raised MySQLError: connect failed: access denied (check the user name and "
                "password) (MySQL error 1045)."
            ),
        ],
        "fails: unknown host": [
            "import_module('pymysql')",
            "connect(...)",
            "raised MySQLError: connect failed: unknown server host (MySQL error 2005).",
        ],
        "fails: certificate": [
            "import_module('pymysql')",
            "connect(...)",
            (
                "raised MySQLError: connect failed: TLS negotiation or certificate "
                "verification failed."
            ),
        ],
        "fails: timeout": [
            "import_module('pymysql')",
            "connect(...)",
            "raised MySQLError: connect failed: timed out.",
        ],
        "fails: network": [
            "import_module('pymysql')",
            "connect(...)",
            "raised MySQLError: connect failed: a network error occurred.",
        ],
        "fails: driver bug": [
            "import_module('pymysql')",
            "connect(...)",
            "raised MySQLError: connect failed: unexpected TypeError.",
        ],
        "PyMySQL missing": [
            "import_module('pymysql')",
            (
                "raised MySQLError: connect failed: PyMySQL is not installed (poetry install "
                "--extras tidb)."
            ),
        ],
    },
    "client": {
        "query": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [(1,)]",
        ],
        "query with parameters": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT `a` FROM `t` WHERE `b` = %s AND `c` = %s', ('x', 2))",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [('v', None), ('w', 1.5)]",
        ],
        "execute": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('CREATE TABLE `t` (`a` INT)', None)",
            "c1.cursor.close()",
            "c1.commit()",
            "returned 0",
        ],
        "one transaction": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('INSERT INTO `t` VALUES (%s, %s)', [1, 'a'])",
            "c1.execute('SELECT `a` FROM `t` WHERE `b` = %s', ('x',))",
            "c1.fetchall()",
            "c1.executemany('INSERT INTO `t` (`a`, `b`) VALUES (%s, %s)', [(2, 'b'), (3, None)])",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [0, [('z',)], 2, 0]",
        ],
        "pooled connection reused": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [(1,)]",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 2', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [(2,)]",
        ],
        "broken idle connection replaced": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.cursor.close()",
            "c1.commit()",
            "returned 0",
            "c1.ping(reconnect=False)",
            "c1.close()",
            "c2.connect()",
            "c2.begin()",
            "c2.cursor()",
            "c2.execute('SELECT 2', None)",
            "c2.cursor.close()",
            "c2.commit()",
            "returned 0",
        ],
        "pool keeps at most pool_size": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c2.connect()",
            "c2.begin()",
            "c2.cursor()",
            "c2.execute('SELECT 2', None)",
            "c2.cursor.close()",
            "c2.commit()",
            "c1.cursor.close()",
            "c1.commit()",
            "c1.close()",
            "returned [0, 0]",
            "c2.ping(reconnect=False)",
            "c2.begin()",
            "c2.cursor()",
            "c2.execute('SELECT 3', None)",
            "c2.fetchall()",
            "c2.cursor.close()",
            "c2.commit()",
            "returned []",
            "c2.close()",
            "returned None",
        ],
        "close then reconnect": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned []",
            "c1.close()",
            "returned None",
            "returned None",
            "c2.connect()",
            "c2.begin()",
            "c2.cursor()",
            "c2.execute('SELECT 2', None)",
            "c2.fetchall()",
            "c2.cursor.close()",
            "c2.commit()",
            "returned []",
        ],
        "statement failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('INSERT INTO `t` VALUES (1)', None)",
            "c1.rollback()",
            "c1.cursor.close()",
            (
                "raised MySQLError: statement failed: permission denied for this statement "
                "(MySQL error 1142)."
            ),
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.rollback()",
            "c1.cursor.close()",
            (
                "raised MySQLError: query failed: permission denied for this statement "
                "(MySQL error 1142)."
            ),
        ],
        "query failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.fetchall()",
            "c1.rollback()",
            "c1.cursor.close()",
            "raised MySQLError: query failed: a network error occurred.",
        ],
        "begin failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.close()",
            (
                "raised MySQLError: begin transaction failed: the server connection was lost "
                "during a query (MySQL error 2013)."
            ),
            "c2.connect()",
            "c2.begin()",
            "c2.cursor()",
            "c2.execute('SELECT 2', None)",
            "c2.fetchall()",
            "c2.cursor.close()",
            "c2.commit()",
            "returned []",
        ],
        "cursor failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.close()",
            (
                "raised MySQLError: begin transaction failed: TLS negotiation or certificate "
                "verification failed."
            ),
        ],
        "commit failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('INSERT INTO `t` VALUES (1)', None)",
            "c1.cursor.close()",
            "c1.commit()",
            "c1.close()",
            (
                "raised MySQLError: commit failed: the transaction commit failed and was "
                "rolled back (MySQL error 8022)."
            ),
            "c2.connect()",
            "c2.begin()",
            "c2.cursor()",
            "c2.execute('SELECT 1', None)",
            "c2.fetchall()",
            "c2.cursor.close()",
            "c2.commit()",
            "returned []",
        ],
        "rollback failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('INSERT INTO `t` VALUES (1)', None)",
            "c1.rollback()",
            "c1.cursor.close()",
            "c1.close()",
            "raised MySQLError: rollback failed: the connection was lost.",
            "c2.connect()",
            "c2.begin()",
            "c2.cursor()",
            "c2.execute('SELECT 1', None)",
            "c2.fetchall()",
            "c2.cursor.close()",
            "c2.commit()",
            "returned []",
        ],
        "cursor close failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [(1,)]",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 2', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [(2,)]",
        ],
        "connection close failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned []",
            "c1.close()",
            "returned None",
        ],
        "the caller's error rolls back": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('INSERT INTO `t` VALUES (%s)', (1,))",
            "c1.rollback()",
            "c1.cursor.close()",
            "raised LookupError: raised by the caller",
        ],
        "read-only client": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.rollback()",
            "c1.cursor.close()",
            (
                "raised ReadOnlyViolation: read-only statement check failed: the statement "
                "could write."
            ),
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.rollback()",
            "c1.cursor.close()",
            (
                "raised ReadOnlyViolation: read-only statement check failed: the statement "
                "could write."
            ),
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.rollback()",
            "c1.cursor.close()",
            (
                "raised ReadOnlyViolation: read-only statement check failed: the statement "
                "could write."
            ),
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT 1', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [(1,)]",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SHOW TABLES', None)",
            "c1.cursor.close()",
            "c1.commit()",
            "returned 0",
            "returned True",
        ],
        "without the statement check": [
            "returned False",
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('DELETE FROM `t`', None)",
            "c1.cursor.close()",
            "c1.commit()",
            "returned 0",
        ],
        "insert batches": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            (
                "c1.executemany('INSERT INTO `events` (`id`, `label`) VALUES (%s, %s)', [(0, "
                "'v0'), (1, 'v1')])"
            ),
            "c1.cursor.close()",
            "c1.commit()",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            (
                "c1.executemany('INSERT INTO `events` (`id`, `label`) VALUES (%s, %s)', [(2, "
                "'v2'), (3, 'v3')])"
            ),
            "c1.cursor.close()",
            "c1.commit()",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.executemany('INSERT INTO `events` (`id`, `label`) VALUES (%s, %s)', [(4, 'v4')])",
            "c1.cursor.close()",
            "c1.commit()",
            "returned 5",
        ],
        "insert batches, default size": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            (
                "c1.executemany('INSERT INTO `events` (`id`, `label`) VALUES (%s, %s)', [(0, "
                "'v0'), (1, 'v1'), (2, 'v2')])"
            ),
            "c1.cursor.close()",
            "c1.commit()",
            "returned 3",
        ],
        "insert batches, short count": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            (
                "c1.executemany('INSERT INTO `events` (`id`, `label`) VALUES (%s, %s)', [(0, "
                "'v0'), (1, 'v1'), (2, 'v2'), (3, 'v3'), (4, 'v4')])"
            ),
            "c1.rollback()",
            "c1.cursor.close()",
            "raised MySQLError: batch insert failed: the server reported a different row count.",
        ],
        "insert batches, server failure": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            (
                "c1.executemany('INSERT INTO `events` (`id`, `label`) VALUES (%s, %s)', [(0, "
                "'v0'), (1, 'v1'), (2, 'v2'), (3, 'v3'), (4, 'v4')])"
            ),
            "c1.rollback()",
            "c1.cursor.close()",
            "raised MySQLError: batch insert failed: duplicate key (MySQL error 1062).",
        ],
        "insert batches, no rows": ["returned 0"],
        "insert batches, invalid identifier": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.rollback()",
            "c1.cursor.close()",
            "raised ValueError: Invalid SQL identifier.",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            "c1.rollback()",
            "c1.cursor.close()",
            "raised ValueError: Invalid SQL identifier.",
        ],
        "insert batches, invalid sizes": [
            "raised ValueError: batch_size must be from 1 to 10000.",
            "raised ValueError: batch_size must be from 1 to 10000.",
            "raised ValueError: batch_size must be from 1 to 10000.",
            "raised ValueError: batch_size must be from 1 to 10000.",
            "raised ValueError: batch_size must be from 1 to 10000.",
        ],
        "invalid pool sizes": [
            "raised ValueError: pool_size must be from 1 to 16.",
            "returned <MySQLClient>",
            "returned <MySQLClient>",
            "raised ValueError: pool_size must be from 1 to 16.",
            "raised ValueError: pool_size must be from 1 to 16.",
            "raised ValueError: pool_size must be from 1 to 16.",
        ],
        "server version": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            "c1.execute('SELECT VERSION()', None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned '8.0.11-TiDB-v8.5.3-serverless'",
        ],
        "tables": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            f"c1.execute({MYSQL_TABLES!r}, None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            (
                "returned {'t1': {'rows': 10, 'data_bytes': 2048, 'index_bytes': 0}, 't2': "
                "{'rows': 0, 'data_bytes': 0, 'index_bytes': 0}, \"b't3'\": {'rows': 5, "
                "'data_bytes': 7, 'index_bytes': 1}}"
            ),
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            f"c1.execute({MYSQL_TABLES!r}, None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned {}",
        ],
        "tables, non-integer size": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            f"c1.execute({MYSQL_TABLES!r}, None)",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            (
                "raised MySQLError: result failed: the server returned a non-integer where "
                "one was expected."
            ),
        ],
        "table exists": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            f"c1.execute({MYSQL_TABLE_EXISTS!r}, ('t1',))",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned True",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            f"c1.execute({MYSQL_TABLE_EXISTS!r}, ('t2',))",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned False",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            f"c1.execute({MYSQL_TABLE_EXISTS!r}, ('t3',))",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned True",
            "raised ValueError: Invalid SQL identifier.",
            "c1.ping(reconnect=False)",
            "c1.begin()",
            "c1.cursor()",
            f"c1.execute({MYSQL_TABLE_EXISTS!r}, ('t4',))",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned False",
        ],
        "columns": [
            "c1.connect()",
            "c1.begin()",
            "c1.cursor()",
            f"c1.execute({MYSQL_COLUMNS!r}, ('t1',))",
            "c1.fetchall()",
            "c1.cursor.close()",
            "c1.commit()",
            "returned [('id', 'int'), ('Name', 'varchar(255)'), (\"b'raw'\", \"b'blob'\")]",
            "raised ValueError: Invalid SQL identifier.",
        ],
    },
    "plans": {
        "observations": {
            "describe": {
                "dataset_id": "example-dataset.observations",
                "catalog_sha256": (
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                ),
                "parquet_sha256": (
                    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                ),
                "content_sha256": (
                    "dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3"
                ),
                "rows": 3,
                "table": "observations__0123456789ab",
                "keys": ["indicator", "country_iso3", "year"],
                "ddl": (
                    "CREATE TABLE `observations__0123456789ab` (\n"
                    "  `indicator` VARCHAR(255) NOT NULL,\n"
                    "  `country_iso3` VARCHAR(255) NOT NULL,\n"
                    "  `year` INT NOT NULL,\n"
                    "  `value` DOUBLE,\n"
                    "  `reference_date` DATE,\n"
                    "  PRIMARY KEY (`indicator`, `country_iso3`, `year`)\n"
                    ")"
                ),
            },
            "table_name": [
                "raised PublicationError: Attempt number out of range.",
                "raised PublicationError: Attempt number out of range.",
                "returned 'observations__0123456789ab'",
                "returned 'observations__0123456789ab_r2'",
                "returned 'observations__0123456789ab_r3'",
                "returned 'observations__0123456789ab_r4'",
                "returned 'observations__0123456789ab_r5'",
                "returned 'observations__0123456789ab_r6'",
                "returned 'observations__0123456789ab_r7'",
                "returned 'observations__0123456789ab_r8'",
                "returned 'observations__0123456789ab_r9'",
                "raised PublicationError: Attempt number out of range.",
                "raised PublicationError: Attempt number out of range.",
            ],
            "expected_families": [
                ("indicator", "text"),
                ("country_iso3", "text"),
                ("year", "int"),
                ("value", "float"),
                ("reference_date", "date"),
            ],
            "column_names": ("indicator", "country_iso3", "year", "value", "reference_date"),
        },
        "measurements": {
            "describe": {
                "dataset_id": "example_2.measurements-v1",
                "catalog_sha256": (
                    "0000000000000000000000000000000000000000000000000000000000000000"
                ),
                "parquet_sha256": (
                    "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
                ),
                "content_sha256": (
                    "1ee12177ac72fb6cc0ffdab7bdbcd8a2767f14da822abe8edf1b41330fd5aa22"
                ),
                "rows": 2,
                "table": "measurements__ffffffffffff",
                "keys": ["id", "code"],
                "ddl": (
                    "CREATE TABLE `measurements__ffffffffffff` (\n"
                    "  `id` BIGINT NOT NULL,\n"
                    "  `code` VARCHAR(255) NOT NULL,\n"
                    "  `label` TEXT,\n"
                    "  `small` SMALLINT,\n"
                    "  `flag` BOOLEAN,\n"
                    "  `amount` DECIMAL(18,3),\n"
                    "  `ratio` DOUBLE,\n"
                    "  `day` DATE,\n"
                    "  `at` DATETIME(6),\n"
                    "  `doc` JSON,\n"
                    "  `n` INT,\n"
                    "  PRIMARY KEY (`id`, `code`)\n"
                    ")"
                ),
            },
            "table_name": [
                "raised PublicationError: Attempt number out of range.",
                "raised PublicationError: Attempt number out of range.",
                "returned 'measurements__ffffffffffff'",
                "returned 'measurements__ffffffffffff_r2'",
                "returned 'measurements__ffffffffffff_r3'",
                "returned 'measurements__ffffffffffff_r4'",
                "returned 'measurements__ffffffffffff_r5'",
                "returned 'measurements__ffffffffffff_r6'",
                "returned 'measurements__ffffffffffff_r7'",
                "returned 'measurements__ffffffffffff_r8'",
                "returned 'measurements__ffffffffffff_r9'",
                "raised PublicationError: Attempt number out of range.",
                "raised PublicationError: Attempt number out of range.",
            ],
            "expected_families": [
                ("id", "int"),
                ("code", "text"),
                ("label", "text"),
                ("small", "int"),
                ("flag", "bool"),
                ("amount", "decimal"),
                ("ratio", "float"),
                ("day", "date"),
                ("at", "datetime"),
                ("doc", "json"),
                ("n", "int"),
            ],
            "column_names": (
                "id",
                "code",
                "label",
                "small",
                "flag",
                "amount",
                "ratio",
                "day",
                "at",
                "doc",
                "n",
            ),
        },
        "one column": {
            "describe": {
                "dataset_id": "x",
                "catalog_sha256": (
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                ),
                "parquet_sha256": (
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                ),
                "content_sha256": (
                    "b5ffc7f9483134fb52006a6e2b484969996930be3c635f1cc32872b809ab94c9"
                ),
                "rows": 0,
                "table": "t__bbbbbbbbbbbb",
                "keys": ["k"],
                "ddl": (
                    "CREATE TABLE `t__bbbbbbbbbbbb` (\n  `k` INT NOT NULL,\n  PRIMARY KEY (`k`)\n)"
                ),
            },
            "table_name": [
                "raised PublicationError: Attempt number out of range.",
                "raised PublicationError: Attempt number out of range.",
                "returned 't__bbbbbbbbbbbb'",
                "returned 't__bbbbbbbbbbbb_r2'",
                "returned 't__bbbbbbbbbbbb_r3'",
                "returned 't__bbbbbbbbbbbb_r4'",
                "returned 't__bbbbbbbbbbbb_r5'",
                "returned 't__bbbbbbbbbbbb_r6'",
                "returned 't__bbbbbbbbbbbb_r7'",
                "returned 't__bbbbbbbbbbbb_r8'",
                "returned 't__bbbbbbbbbbbb_r9'",
                "raised PublicationError: Attempt number out of range.",
                "raised PublicationError: Attempt number out of range.",
            ],
            "expected_families": [("k", "int")],
            "column_names": ("k",),
        },
        "longest name": {
            "describe": {
                "dataset_id": (
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                    "aaaaaaaa"
                ),
                "catalog_sha256": (
                    "1111111111111111111111111111111111111111111111111111111111111111"
                ),
                "parquet_sha256": (
                    "2222222222222222222222222222222222222222222222222222222222222222"
                ),
                "content_sha256": (
                    "aa0bc3739dee53b2b9a6744ffc03b1746b01ad3ca9e81948d8fe9d6e5cbd7133"
                ),
                "rows": 1,
                "table": "nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222",
                "keys": ["k"],
                "ddl": (
                    "CREATE TABLE "
                    "`nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222` (\n"
                    "  `k` VARCHAR(255) NOT NULL,\n"
                    "  `v` DECIMAL(65,30),\n"
                    "  PRIMARY KEY (`k`)\n"
                    ")"
                ),
            },
            "table_name": [
                "raised PublicationError: Attempt number out of range.",
                "raised PublicationError: Attempt number out of range.",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222'",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222_r2'",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222_r3'",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222_r4'",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222_r5'",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222_r6'",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222_r7'",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222_r8'",
                "returned 'nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn__222222222222_r9'",
                "raised PublicationError: Attempt number out of range.",
                "raised PublicationError: Attempt number out of range.",
            ],
            "expected_families": [("k", "text"), ("v", "decimal")],
            "column_names": ("k", "v"),
        },
        "refused sources": {
            "duplicate keys": "raised PublicationError: The source has duplicate keys.",
            "NULL key": "raised PublicationError: A key column holds NULL.",
            "key too long": "raised PublicationError: A key value is too long for its index.",
            "key at the limit": (
                "returned 'CREATE TABLE `t` (\\n  `indicator` VARCHAR(255) NOT "
                "NULL,\\n  `country_iso3` VARCHAR(255) NOT NULL,\\n  `year` INT "
                "NOT NULL,\\n  `value` DOUBLE,\\n  `reference_date` DATE,\\n  "
                "PRIMARY KEY (`indicator`, `country_iso3`, `year`)\\n)'"
            ),
            "non-finite value": "raised PublicationError: A non-finite number cannot be published.",
            "unsupported value": "raised PublicationError: Unsupported value type object.",
            "unsupported logical type": (
                "raised ValueError: No MySQL mapping for logical type 'GEOMETRY'."
            ),
            "invalid table name": (
                "raised PublicationError: Invalid dataset identifier or table name."
            ),
            "invalid dataset": "raised PublicationError: Invalid dataset identifier or table name.",
            "short pin": (
                "raised PublicationError: Catalogue and Parquet pins must be SHA-256 digests."
            ),
            "missing key column": (
                "raised PublicationError: Keys must be a non-empty subset of distinct columns."
            ),
        },
        "module": {
            "LEDGER": "dpl_publications",
            "MAX_ATTEMPTS": 9,
            "LEDGER_DDL": (
                "CREATE TABLE IF NOT EXISTS `dpl_publications` (\n"
                "  `dataset_id` VARCHAR(128) NOT NULL,\n"
                "  `parquet_sha256` CHAR(64) NOT NULL,\n"
                "  `catalog_sha256` CHAR(64) NOT NULL,\n"
                "  `content_sha256` CHAR(64) NOT NULL,\n"
                "  `table_name` VARCHAR(64) NOT NULL,\n"
                "  `row_count` BIGINT NOT NULL,\n"
                "  `accepted_at` DATETIME(6) NOT NULL,\n"
                "  PRIMARY KEY (`dataset_id`, `parquet_sha256`),\n"
                "  UNIQUE KEY `uk_table_name` (`table_name`)\n"
                ")"
            ),
            "__all__": [
                "LEDGER",
                "LedgerEntry",
                "MySQLSink",
                "MySQLVerifier",
                "PublicationError",
                "PublicationPlan",
                "Receipt",
                "SourceTable",
                "canonical_sha256",
                "publish",
                "read_parquet_rows",
                "verify",
            ],
        },
    },
    "publish": {
        "published": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"writer.execute({MYSQL_OBSERVATIONS_DDL!r}, None)",
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.A', 'AAA', 2020, "
                "228000000000.0, datetime.date(2020, 12, 31)), ('IND.A', 'AAA', 2021, 0.1, "
                "datetime.date(2021, 12, 31))))"
            ),
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.B', 'BBB', 2020, "
                "None, datetime.date(2020, 12, 31)),))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            (
                f"writer.execute({MYSQL_LEDGER_INSERT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'observations__0123456789ab', 3, datetime.datetime(2026, 12, 6, 12, 0)))"
            ),
            f"reader.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"reader.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            (
                "returned {'status': 'published', 'dataset_id': "
                "'example-dataset.observations', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'content_sha256': "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'table': 'observations__0123456789ab', 'rows': 3, 'rows_written': 3, "
                "'gates': {'schema': 'passed', 'row-count': 'passed', 'content-sha256': "
                "'passed', 'ledger': 'passed'}, 'orphans': [], 'started_at': "
                "'2026-12-06T12:00:00+00:00', 'finished_at': '2026-12-06T12:00:00+00:00'}"
            ),
        ],
        "published, every type": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('measurements__ffffffffffff',))",
            (
                "writer.execute('CREATE TABLE `measurements__ffffffffffff` (\\n  `id` BIGINT "
                "NOT NULL,\\n  `code` VARCHAR(255) NOT NULL,\\n  `label` TEXT,\\n  `small` "
                "SMALLINT,\\n  `flag` BOOLEAN,\\n  `amount` DECIMAL(18,3),\\n  `ratio` "
                "DOUBLE,\\n  `day` DATE,\\n  `at` DATETIME(6),\\n  `doc` JSON,\\n  `n` "
                "INT,\\n  PRIMARY KEY (`id`, `code`)\\n)', None)"
            ),
            (
                "writer.executemany('INSERT INTO `measurements__ffffffffffff` (`id`, `code`, "
                "`label`, `small`, `flag`, `amount`, `ratio`, `day`, `at`, `doc`, `n`) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)', ((1, 'a', 'first', 3, "
                "True, Decimal('1.500'), -0.0, datetime.date(2026, 1, 2), "
                "datetime.datetime(2026, 1, 2, 3, 4, 5, 6), '{\"k\": [1, 2]}', None), (2, "
                "'\xe9', None, -32768, False, Decimal('-0.001'), 1e-300, datetime.date(1970, "
                "1, 1), datetime.datetime(1970, 1, 1, 0, 0), 'null', 2147483647)))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('measurements__ffffffffffff',))",
            (
                "reader.execute('SELECT `id`, `code`, `label`, `small`, `flag`, `amount`, "
                "`ratio`, `day`, `at`, `doc`, `n` FROM `measurements__ffffffffffff`', None)"
            ),
            (
                f"writer.execute({MYSQL_LEDGER_INSERT!r}, ('example_2.measurements-v1', "
                "'ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff', "
                "'0000000000000000000000000000000000000000000000000000000000000000', "
                "'1ee12177ac72fb6cc0ffdab7bdbcd8a2767f14da822abe8edf1b41330fd5aa22', "
                "'measurements__ffffffffffff', 2, datetime.datetime(2026, 12, 6, 12, 0)))"
            ),
            f"reader.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"reader.execute({MYSQL_LEDGER_SELECT!r}, ('example_2.measurements-v1', "
                "'ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'))"
            ),
            (
                "returned {'status': 'published', 'dataset_id': 'example_2.measurements-v1', "
                "'catalog_sha256': "
                "'0000000000000000000000000000000000000000000000000000000000000000', "
                "'parquet_sha256': "
                "'ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff', "
                "'content_sha256': "
                "'1ee12177ac72fb6cc0ffdab7bdbcd8a2767f14da822abe8edf1b41330fd5aa22', "
                "'table': 'measurements__ffffffffffff', 'rows': 2, 'rows_written': 2, "
                "'gates': {'schema': 'passed', 'row-count': 'passed', 'content-sha256': "
                "'passed', 'ledger': 'passed'}, 'orphans': [], 'started_at': "
                "'2026-12-06T12:00:00+00:00', 'finished_at': '2026-12-06T12:00:00+00:00'}"
            ),
        ],
        "reused": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"writer.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            (
                "returned {'status': 'reused', 'dataset_id': 'example-dataset.observations', "
                "'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'content_sha256': "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'table': 'observations__0123456789ab', 'rows': 3, 'rows_written': 0, "
                "'gates': {'schema': 'passed', 'row-count': 'passed', 'content-sha256': "
                "'passed'}, 'orphans': [], 'started_at': '2026-12-06T12:00:00+00:00', "
                "'finished_at': '2026-12-06T12:00:00+00:00'}"
            ),
        ],
        "ledger records other content": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"writer.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            "raised PublicationError: The ledger records different content for this Parquet pin.",
        ],
        "recovered": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            (
                f"writer.execute({MYSQL_LEDGER_INSERT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'observations__0123456789ab', 3, datetime.datetime(2026, 12, 6, 12, 0)))"
            ),
            f"reader.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"reader.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            (
                "returned {'status': 'recovered', 'dataset_id': "
                "'example-dataset.observations', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'content_sha256': "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'table': 'observations__0123456789ab', 'rows': 3, 'rows_written': 0, "
                "'gates': {'schema': 'passed', 'row-count': 'passed', 'content-sha256': "
                "'passed', 'ledger': 'passed'}, 'orphans': [], 'started_at': "
                "'2026-12-06T12:00:00+00:00', 'finished_at': '2026-12-06T12:00:00+00:00'}"
            ),
        ],
        "orphan, then published under a new name": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r2',))",
            (
                "writer.execute('CREATE TABLE `observations__0123456789ab_r2` (\\n  "
                "`indicator` VARCHAR(255) NOT NULL,\\n  `country_iso3` VARCHAR(255) NOT "
                "NULL,\\n  `year` INT NOT NULL,\\n  `value` DOUBLE,\\n  `reference_date` "
                "DATE,\\n  PRIMARY KEY (`indicator`, `country_iso3`, `year`)\\n)', None)"
            ),
            (
                "writer.executemany('INSERT INTO `observations__0123456789ab_r2` "
                "(`indicator`, `country_iso3`, `year`, `value`, `reference_date`) VALUES "
                "(%s, %s, %s, %s, %s)', (('IND.A', 'AAA', 2020, 228000000000.0, "
                "datetime.date(2020, 12, 31)), ('IND.A', 'AAA', 2021, 0.1, "
                "datetime.date(2021, 12, 31))))"
            ),
            (
                "writer.executemany('INSERT INTO `observations__0123456789ab_r2` "
                "(`indicator`, `country_iso3`, `year`, `value`, `reference_date`) VALUES "
                "(%s, %s, %s, %s, %s)', (('IND.B', 'BBB', 2020, None, datetime.date(2020, "
                "12, 31)),))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r2',))",
            (
                "reader.execute('SELECT `indicator`, `country_iso3`, `year`, `value`, "
                "`reference_date` FROM `observations__0123456789ab_r2`', None)"
            ),
            (
                f"writer.execute({MYSQL_LEDGER_INSERT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'observations__0123456789ab_r2', 3, datetime.datetime(2026, 12, 6, 12, 0)))"
            ),
            f"reader.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"reader.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            (
                "returned {'status': 'published', 'dataset_id': "
                "'example-dataset.observations', 'catalog_sha256': "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'parquet_sha256': "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'content_sha256': "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'table': 'observations__0123456789ab_r2', 'rows': 3, 'rows_written': 3, "
                "'gates': {'schema': 'passed', 'row-count': 'passed', 'content-sha256': "
                "'passed', 'ledger': 'passed'}, 'orphans': ['observations__0123456789ab'], "
                "'started_at': '2026-12-06T12:00:00+00:00', 'finished_at': "
                "'2026-12-06T12:00:00+00:00'}"
            ),
        ],
        "every attempt holds an incomplete table": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r2',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r2',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r3',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r3',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r4',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r4',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r5',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r5',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r6',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r6',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r7',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r7',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r8',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r8',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab_r9',))",
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab_r9',))",
            (
                "raised PublicationError: Every attempt name holds an incomplete table; an "
                "administrator must remove the orphans (tidb cleanup) before publishing "
                "again."
            ),
        ],
        "schema differs after loading": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"writer.execute({MYSQL_OBSERVATIONS_DDL!r}, None)",
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.A', 'AAA', 2020, "
                "228000000000.0, datetime.date(2020, 12, 31)), ('IND.A', 'AAA', 2021, 0.1, "
                "datetime.date(2021, 12, 31))))"
            ),
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.B', 'BBB', 2020, "
                "None, datetime.date(2020, 12, 31)),))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            (
                "raised PublicationError: Schema of observations__0123456789ab differs from "
                "the contract. The table observations__0123456789ab was not accepted and is "
                "an orphan."
            ),
        ],
        "row count differs after loading": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"writer.execute({MYSQL_OBSERVATIONS_DDL!r}, None)",
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.A', 'AAA', 2020, "
                "228000000000.0, datetime.date(2020, 12, 31)), ('IND.A', 'AAA', 2021, 0.1, "
                "datetime.date(2021, 12, 31))))"
            ),
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.B', 'BBB', 2020, "
                "None, datetime.date(2020, 12, 31)),))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            (
                "raised PublicationError: Row count of observations__0123456789ab differs "
                "from the source. The table observations__0123456789ab was not accepted and "
                "is an orphan."
            ),
        ],
        "content differs after loading": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"writer.execute({MYSQL_OBSERVATIONS_DDL!r}, None)",
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.A', 'AAA', 2020, "
                "228000000000.0, datetime.date(2020, 12, 31)), ('IND.A', 'AAA', 2021, 0.1, "
                "datetime.date(2021, 12, 31))))"
            ),
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.B', 'BBB', 2020, "
                "None, datetime.date(2020, 12, 31)),))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            (
                "raised PublicationError: Content of observations__0123456789ab differs from "
                "the source. The table observations__0123456789ab was not accepted and is an "
                "orphan."
            ),
        ],
        "acceptance not visible to the reader": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"writer.execute({MYSQL_OBSERVATIONS_DDL!r}, None)",
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.A', 'AAA', 2020, "
                "228000000000.0, datetime.date(2020, 12, 31)), ('IND.A', 'AAA', 2021, 0.1, "
                "datetime.date(2021, 12, 31))))"
            ),
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.B', 'BBB', 2020, "
                "None, datetime.date(2020, 12, 31)),))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            (
                f"writer.execute({MYSQL_LEDGER_INSERT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'observations__0123456789ab', 3, datetime.datetime(2026, 12, 6, 12, 0)))"
            ),
            f"reader.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            "raised PublicationError: The reader cannot see the recorded acceptance.",
        ],
        "reader sees another table accepted": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"writer.execute({MYSQL_OBSERVATIONS_DDL!r}, None)",
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.A', 'AAA', 2020, "
                "228000000000.0, datetime.date(2020, 12, 31)), ('IND.A', 'AAA', 2021, 0.1, "
                "datetime.date(2021, 12, 31))))"
            ),
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.B', 'BBB', 2020, "
                "None, datetime.date(2020, 12, 31)),))"
            ),
            f"reader.execute({MYSQL_COLUMNS!r}, ('observations__0123456789ab',))",
            f"reader.execute({MYSQL_OBSERVATIONS_SELECT!r}, None)",
            (
                f"writer.execute({MYSQL_LEDGER_INSERT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef', "
                "'cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc', "
                "'dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47a5591637f717dcfd77f3', "
                "'observations__0123456789ab', 3, datetime.datetime(2026, 12, 6, 12, 0)))"
            ),
            f"reader.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"reader.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            "raised PublicationError: The reader cannot see the recorded acceptance.",
        ],
        "short batch": [
            f"writer.execute({MYSQL_LEDGER_DDL!r}, None)",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('observations__0123456789ab',))",
            f"writer.execute({MYSQL_OBSERVATIONS_DDL!r}, None)",
            (
                f"writer.executemany({MYSQL_OBSERVATIONS_INSERT!r}, (('IND.A', 'AAA', 2020, "
                "228000000000.0, datetime.date(2020, 12, 31)), ('IND.A', 'AAA', 2021, 0.1, "
                "datetime.date(2021, 12, 31))))"
            ),
            "writer.rollback()",
            "raised MySQLError: batch insert failed: the server reported a different row count.",
        ],
        "accepted, as a datetime": [
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"writer.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            (
                "returned LedgerEntry(dataset_id='example-dataset.observations', "
                "parquet_sha256='0123456789abcdef0123456789abcdef0123456789ab"
                "cdef0123456789abcdef', "
                "catalog_sha256='cccccccccccccccccccccccccccccccccccccccccccc"
                "cccccccccccccccccccc', "
                "content_sha256='dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47"
                "a5591637f717dcfd77f3', table='observations__0123456789ab', rows=3, "
                "accepted_at='2026-12-06T12:00:00.123456')"
            ),
        ],
        "accepted, as text": [
            f"reader.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"reader.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            (
                "returned LedgerEntry(dataset_id='example-dataset.observations', "
                "parquet_sha256='0123456789abcdef0123456789abcdef0123456789ab"
                "cdef0123456789abcdef', "
                "catalog_sha256='cccccccccccccccccccccccccccccccccccccccccccc"
                "cccccccccccccccccccc', "
                "content_sha256='dc0ab6ed6ddb3e5d6b4902182e958dcbd0c44a72cc47"
                "a5591637f717dcfd77f3', table='observations__0123456789ab', rows=3, "
                "accepted_at='2026-12-06 12:00:00')"
            ),
        ],
        "accepted, no ledger": [
            f"writer.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            "returned None",
        ],
        "accepted, no entry": [
            f"reader.execute({MYSQL_TABLE_EXISTS!r}, ('dpl_publications',))",
            (
                f"reader.execute({MYSQL_LEDGER_SELECT!r}, ('example-dataset.observations', "
                "'0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef'))"
            ),
            "returned None",
        ],
        "client kinds": [
            "raised PublicationError: The sink needs a writer client.",
            "raised PublicationError: The verifier needs a read-only client.",
            "returned <MySQLSink>",
            "returned <MySQLVerifier>",
        ],
    },
    "parquet": {
        "every type": [
            (
                "returned (('a', 'x', -128, 2020, 4611686018427387904, 18446744073709551615, "
                "1.5, 0.1, True, datetime.date(2020, 1, 1), datetime.datetime(2026, 1, 2, 3, "
                "4, 5, 6), Decimal('1.500'), b'\\x00\\x01', '{\"k\": [1, 2]}'), ('\xe9', '', "
                "0, None, 0, 0, 0.10000000149011612, -0.0, False, datetime.date(1970, 1, 1), "
                "None, Decimal('-0.001'), b'', 'null'), (None, 'y', 127, -1, "
                "-9223372036854775808, 1, None, 1e+300, None, None, datetime.datetime(1970, "
                "1, 1, 0, 0), None, None, None))"
            )
        ],
        "contract as a tuple of tuples": [
            (
                "returned (('a', 'x', -128, 2020, 4611686018427387904, 18446744073709551615, "
                "1.5, 0.1, True, datetime.date(2020, 1, 1), datetime.datetime(2026, 1, 2, 3, "
                "4, 5, 6), Decimal('1.500'), b'\\x00\\x01', '{\"k\": [1, 2]}'), ('\xe9', '', "
                "0, None, 0, 0, 0.10000000149011612, -0.0, False, datetime.date(1970, 1, 1), "
                "None, Decimal('-0.001'), b'', 'null'), (None, 'y', 127, -1, "
                "-9223372036854775808, 1, None, 1e+300, None, None, datetime.datetime(1970, "
                "1, 1, 0, 0), None, None, None))"
            )
        ],
        "row count differs": [
            "raised PublicationError: Parquet row count differs from the catalogue.",
            "raised PublicationError: Parquet row count differs from the catalogue.",
        ],
        "columns differ": [
            "raised PublicationError: Parquet columns differ from the table contract.",
            "raised PublicationError: Parquet columns differ from the table contract.",
            "raised PublicationError: Parquet columns differ from the table contract.",
            "raised PublicationError: Parquet columns differ from the table contract.",
            "raised PublicationError: Parquet columns differ from the table contract.",
        ],
        "columns are checked before the row count": [
            "raised PublicationError: Parquet columns differ from the table contract."
        ],
        "empty": [
            "returned ()",
            "raised PublicationError: Parquet row count differs from the catalogue.",
        ],
        "non-finite: nan": [
            "raised PublicationError: A non-finite number cannot be published.",
            "raised PublicationError: Parquet row count differs from the catalogue.",
        ],
        "non-finite: inf": [
            "raised PublicationError: A non-finite number cannot be published.",
            "raised PublicationError: Parquet row count differs from the catalogue.",
        ],
        "non-finite: -inf": [
            "raised PublicationError: A non-finite number cannot be published.",
            "raised PublicationError: Parquet row count differs from the catalogue.",
        ],
        "non-finite: float32 nan": [
            "raised PublicationError: A non-finite number cannot be published.",
            "raised PublicationError: Parquet row count differs from the catalogue.",
        ],
        "pyarrow loaded on first use": ["import_module('pyarrow.parquet')", "returned ()"],
        "pyarrow missing": [
            "import_module('pyarrow.parquet')",
            "raised ModuleNotFoundError: No module named 'pyarrow.parquet'",
        ],
    },
}

MYSQL_MODULES = SimpleNamespace(
    client=mysql_client,
    types=mysql_column_types,
    publication=mysql_publication,
    parquet=parquet,
    tidb=tidb,
)
"""This package's modules, in the roles the scenarios give the lab's."""
MYSQL_CASES = [(scenario, case) for scenario, cases in MYSQL_FROZEN.items() for case in cases]


@pytest.fixture(scope="module")
def mysql_reports(tmp_path_factory: pytest.TempPathFactory) -> dict[str, dict[str, Any]]:
    """Every scenario run once on this package's modules."""
    root = tmp_path_factory.mktemp("mysql")
    return {name: run(MYSQL_MODULES, root) for name, run in MYSQL_SCENARIOS.items()}


@pytest.mark.parametrize(("scenario", "case"), MYSQL_CASES)
def test_mysql_and_parquet_calls_and_outcomes_are_frozen(
    mysql_reports: dict[str, dict[str, Any]], scenario: str, case: str
) -> None:
    assert mysql_reports[scenario][case] == MYSQL_FROZEN[scenario][case]


def test_every_mysql_and_parquet_case_is_frozen(mysql_reports: dict[str, dict[str, Any]]) -> None:
    assert {name: set(cases) for name, cases in mysql_reports.items()} == {
        name: set(cases) for name, cases in MYSQL_FROZEN.items()
    }


def test_mysql_ledger_and_table_statements_are_frozen() -> None:
    """The ledger DDL, and the example table's DDL and name, byte for byte."""
    assert mysql_publication.LEDGER == "dpl_publications"
    assert mysql_publication.LEDGER_DDL == MYSQL_LEDGER_DDL
    plan = _plan(MYSQL_MODULES, "observations")
    assert plan.table_name() == "observations__0123456789ab"
    assert plan.ddl(plan.table_name()) == MYSQL_OBSERVATIONS_DDL


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
