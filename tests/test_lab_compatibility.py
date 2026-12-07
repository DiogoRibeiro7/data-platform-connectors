"""Byte-equality with data-platform-lab at the source commit.

Object keys, on-disk paths and temporary names, the S3 selection embedded in hashed job files,
and the role descriptions the lab prints as JSON must not change when the lab starts importing
these modules from here: data and reports already written depend on them. Every expected value
below was computed by running the lab's own code at ``SOURCE_COMMIT`` (a ``git archive`` export
of ``python/src`` with DataExcept 1.2.0) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and
frozen here. All inputs are neutral examples.
"""

from __future__ import annotations

import json
import pathlib
from pathlib import Path
from typing import Any, cast

import pytest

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


def test_the_values_were_frozen_from_the_provenance_commit() -> None:
    provenance = Path(__file__).resolve().parents[1] / "PROVENANCE.md"
    assert f"Source commit: `{SOURCE_COMMIT}`" in provenance.read_text(encoding="utf-8")
