"""Byte-equality with data-platform-lab at the source commit.

Object keys, on-disk paths and temporary names, the S3 selection embedded in hashed job files,
the role and provider-settings descriptions and errors the lab prints as JSON, the connection
options built from those settings, and the synthetic vectors and distances its probes compare
must not change when the lab starts importing these modules from here: data and reports already
written depend on them. Every expected value below was computed by running the lab's own code at
``SOURCE_COMMIT`` (a ``git archive`` export of ``python/src`` with DataExcept 1.2.0) on Python
3.11, 3.12, 3.13 and 3.14, which agreed, and frozen here. All inputs are neutral examples.
"""

from __future__ import annotations

import base64
import hashlib
import json
import pathlib
from pathlib import Path
from typing import Any, cast
from urllib.parse import quote_plus

import pytest
from data_platform_core.config.errors import ConfigurationError

from data_platform_connectors import vector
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
from data_platform_connectors.relational.postgresql import neon
from data_platform_connectors.relational.tidb import settings as tidb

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


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
