"""Package surface: every module imports, the version matches, drivers stay optional."""

from __future__ import annotations

import ast
import importlib
import importlib.metadata
import pkgutil
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from data_platform_core.storage import store as core_store
from dataexcept import DependencyError

import data_platform_connectors
from data_platform_connectors.object_storage import local, s3
from data_platform_connectors.object_storage.selection import S3Storage

MODULES = sorted(
    info.name
    for info in pkgutil.walk_packages(
        data_platform_connectors.__path__, f"{data_platform_connectors.__name__}."
    )
)
PACKAGE_ROOT = Path(data_platform_connectors.__file__ or "").parent
MISSING_BOTO3 = "boto3 is required for the S3 infrastructure adapter"
DRIVERS = (
    "boto3",
    "botocore",
    "s3transfer",
    "psycopg",
    "pymysql",
    "pymongo",
    "duckdb",
    "pyarrow",
    "google",
)
"""Drivers and SDKs that connectors use, or are planned to use, only as optional extras."""


def _run(script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), *MODULES],
        capture_output=True,
        text=True,
        check=False,
    )


def test_version_matches_the_distribution() -> None:
    assert data_platform_connectors.__version__ == importlib.metadata.version(
        "data-platform-connectors"
    )


def test_the_distribution_requires_core_and_dataexcept_and_offers_the_s3_extra() -> None:
    requirements = importlib.metadata.requires("data-platform-connectors") or []
    core = [item for item in requirements if item.startswith("data-platform-core")]
    assert core and "data-platform-core.git@v0.1.0" in core[0]
    assert any(
        item.lower().startswith("dataexcept") and "extra" not in item for item in requirements
    )
    boto3 = [item for item in requirements if item.startswith("boto3")]
    assert boto3 and boto3[0].endswith('extra == "s3"')


@pytest.mark.parametrize("name", MODULES)
def test_every_module_imports(name: str) -> None:
    importlib.import_module(name)


def test_importing_every_module_loads_no_driver() -> None:
    """Drivers are imported on first use, never at module import, even when installed."""
    result = _run(
        f"""
        import importlib, sys
        for name in sys.argv[1:]:
            importlib.import_module(name)
        loaded = {{name.split(".")[0] for name in sys.modules}}
        assert not loaded & set({DRIVERS!r}), sorted(loaded)
        """
    )
    assert result.returncode == 0, result.stderr


def test_every_module_imports_without_any_driver() -> None:
    """With no extra installed at all, every module still imports."""
    result = _run(
        f"""
        import importlib, sys
        for driver in {DRIVERS!r}:
            sys.modules[driver] = None  # as if no extra were installed
        for name in sys.argv[1:]:
            importlib.import_module(name)
        """
    )
    assert result.returncode == 0, result.stderr


def test_every_module_imports_without_the_s3_extra() -> None:
    """Without boto3 every module imports, and the S3 client factory names the dependency."""
    result = _run(
        f"""
        import importlib, sys
        sys.modules["boto3"] = None  # as if the s3 extra were not installed
        sys.modules["botocore"] = None
        for name in sys.argv[1:]:
            importlib.import_module(name)
        from dataexcept import DependencyError
        from data_platform_connectors.object_storage.s3 import S3BlobStore
        try:
            S3BlobStore.from_boto3(bucket="example-bucket")
        except DependencyError as error:
            assert {MISSING_BOTO3!r} in str(error), str(error)
        else:
            raise AssertionError("from_boto3 succeeded without boto3")
        """
    )
    assert result.returncode == 0, result.stderr


def test_missing_boto3_is_a_dependency_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "boto3", None)
    with pytest.raises(DependencyError, match=MISSING_BOTO3) as error:
        s3.S3BlobStore.from_boto3(bucket="example-bucket")
    assert isinstance(error.value.__cause__, ModuleNotFoundError)
    with pytest.raises(DependencyError, match=MISSING_BOTO3):
        S3Storage("example-bucket").open()


@pytest.mark.parametrize(
    "path", sorted(PACKAGE_ROOT.rglob("__init__.py")), ids=lambda path: path.parent.name
)
def test_package_init_modules_import_nothing(path: Path) -> None:
    """Importing a category never loads a driver: ``__init__`` modules hold no imports."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    assert ast.get_docstring(tree)
    assert not [node for node in ast.walk(tree) if isinstance(node, ast.Import | ast.ImportFrom)]
    if path.parent != PACKAGE_ROOT:
        assert len(tree.body) == 1, "a subpackage __init__ holds its docstring only"


def test_the_storage_contract_is_core_s(tmp_path: Path) -> None:
    """The contract is re-exported, not copied: classes are identical across both packages."""
    assert local.StorageKeyError is core_store.StorageKeyError
    assert local.StoredObject is core_store.StoredObject
    assert local.BlobStore is core_store.BlobStore
    store = local.LocalBlobStore(tmp_path)
    assert isinstance(store, core_store.BlobStore)
    assert type(store.put_bytes("a.txt", b"a")) is core_store.StoredObject
    with pytest.raises(core_store.StorageKeyError):
        store.get_bytes("../a.txt")
    remote = s3.S3BlobStore(cast(Any, SimpleNamespace(put_object=dict)), "example-bucket")
    assert isinstance(remote, core_store.BlobStore)
    assert type(remote.put_bytes("a.txt", b"a")) is core_store.StoredObject
    with pytest.raises(core_store.StorageKeyError):
        remote.exists("../a.txt")
