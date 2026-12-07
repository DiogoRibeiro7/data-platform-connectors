# Provenance

This repository starts with a fresh history
([ADR 0003](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0003-extraction-without-history-rewrite.md)).
Every extracted file comes from one commit of the source repository, whose full history stays
there unmodified.

- Source repository: <https://github.com/DiogoRibeiro7/data-platform-lab>
- Source commit: `d8ad4d5172dd04691b3c634fe0d9690c249b4dc3` (`main`, "Merge pull request #180
  from DiogoRibeiro7/refactor/parquet-row-reader", 2026-12-07)
- Licence: MIT, with the source repository's copyright notice ([LICENSE](LICENSE))
- Depends on: `data-platform-core` `v0.1.0`. The lab modules this code imports from
  (`config/environment.py`, `config/errors.py`, `config/secrets.py`, `config/dotenv.py`) are
  identical at the source commit to their core copies, apart from the package name.

Treatments:

- **copied** - the file is byte-for-byte the original except on import lines, where
  `data_platform_lab` modules became the `data_platform_core` or `data_platform_connectors`
  module listed below, and Ruff's import sorting regrouped them (core is a third-party package
  here);
- **slice** - the named definitions are copied byte-for-byte from the original, in their original
  order; the differences are listed;
- **adapted** - derived from the original, with the changes described;
- **new** - written for this repository.

Import mapping, applied in every copied file:

| Lab module | Here |
|---|---|
| `data_platform_lab.storage.local` | `data_platform_connectors.object_storage.local` |
| `data_platform_lab.storage.s3` | `data_platform_connectors.object_storage.s3` |
| `data_platform_lab.storage.config` | `data_platform_connectors.object_storage.selection` |
| `data_platform_lab.config.object_storage` | `data_platform_connectors.object_storage.roles` |
| `data_platform_lab.config.cloudflare` | `data_platform_connectors.object_storage.r2`, imported as `cloudflare` so the code that uses it is unchanged |
| `data_platform_lab.config.environment`, `.config.errors`, `.config.secrets` | `data_platform_core.config.environment`, `.config.errors`, `.config.secrets` |
| `data_platform_lab.storage` (`BlobStore`, `StorageKeyError`, `StoredObject`) | `data_platform_core.storage.store`, re-exported by `object_storage.local` |

## Package: `src/data_platform_connectors`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `__init__.py` | - | new: package docstring and `__version__` |
| `py.typed` | - | new: PEP 561 marker |
| `object_storage/__init__.py` | - | new: docstring only; it imports none of its modules (the lab's `storage/__init__.py` imports the S3 adapter and stays in the lab) |
| `object_storage/local.py` | `python/src/data_platform_lab/storage/local.py` | slice: lines 1-4 and 6 (docstring, `from __future__`, the `pathlib` import) and 39-128 (`normalize_key`, `LocalBlobStore`), unchanged. Left out: lines 5 and 7 (`dataclasses` and `typing` imports) and 9-36 (`StorageKeyError`, `StoredObject`, `BlobStore`), which core 0.1.0 holds as `data_platform_core.storage.store`. Added: one comment line and the three explicit re-exports `from data_platform_core.storage.store import X as X`, so the classes are core's own |
| `object_storage/s3.py` | `python/src/data_platform_lab/storage/s3.py` | copied; also the `S3BlobStore` class docstring (line 61) cross-references `~data_platform_core.storage.store.BlobStore` instead of `~data_platform_lab.storage.BlobStore`. The module global `import_module`, `MAX_ATTEMPTS` and every error message are unchanged |
| `object_storage/selection.py` | `python/src/data_platform_lab/storage/config.py` | copied |
| `object_storage/roles.py` | `python/src/data_platform_lab/config/object_storage.py` | copied (`r2` imported as `cloudflare`; core imports grouped before connectors imports). `ROLES` and `CURATED_PREFIX` describe the lab's curated archive layout and are kept as they are |
| `object_storage/r2.py` | `python/src/data_platform_lab/config/cloudflare.py` | adapted: the docstring's permission-boundary paragraph (lines 11-15) is reworded to name no bucket and no longer points to the lab's `docs/configuration.md`; the code (lines 18-82) is unchanged |

## Tests: `tests`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `test_object_storage_local.py` | `python/tests/test_storage_local.py` | copied: the one import line now names `data_platform_connectors.object_storage.local` (wrapped by Ruff) |
| `test_object_storage_s3.py` | `python/tests/test_storage_s3.py` | slice: lines 1-171 (the in-memory S3 client and the adapter tests), with the imports rewritten (`BlobStore` from `object_storage.local`, `S3BlobStore` from `object_storage.s3`) and the `import_module` patch target now `data_platform_connectors.object_storage.s3.import_module`. Left out: lines 172-191, the three storage CLI tests (`run_storage_smoke`, `_build_parser`), and the imports only they used (`pathlib.Path`, `LocalBlobStore`, `storage.cli`); the CLI stays in the lab |
| `test_object_storage_roles.py` | `python/tests/test_config_object_storage.py` | adapted: imports rewritten as in the mapping above (`r2` imported as `cloudflare`); the two `from_boto3` patch targets now name `data_platform_connectors.object_storage.s3`; neutral fixtures replace the lab's real bucket names (`example-curated` at lines 32, 47, 149, 198 and 221; `example-mirror` at line 84). Nothing else changed |
| `test_object_storage_selection.py` | `python/tests/test_ons_pay_s3_storage.py`, `python/tests/test_registry_fetch.py` | adapted and new: `test_invalid_location_configuration_is_rejected_without_echoing_values` is lines 217-245 of the first file, with the `SECRET` placeholder of line 38 of the second, plus two assertions (the exact message, and that the original error is suppressed); the argument, opening and valid-location tests are new (the rest of that file tests a lab pipeline) |
| `test_object_storage_s3_client.py` | - | new: the arguments `from_boto3` passes to `botocore.config.Config` and `boto3.client`, and a real client built offline when the `s3` extra is installed |
| `test_lab_compatibility.py` | - | new: byte-equality with the lab. Expected values were computed by running the lab's code at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and frozen: `normalize_key` on 39 inputs, `S3BlobStore` key prefixes, `_remote_key` and `_location`, the `LocalBlobStore` files, directories, temporary names and listings, `S3Storage.to_dict()` and its job-file serialization, and the `describe()` and `describe_roles()` reports |
| `test_dependency_boundary.py` | - | new, after core's: standard library, core and DataExcept everywhere; `boto3` and `botocore` only in `object_storage.s3`; the lab, the higher layers, the deployment package and relative imports refused |
| `test_package.py` | - | new, after core's: version, distribution requirements, every module imports with and without `boto3`, no driver loaded at import, `__init__` modules import nothing, the contract classes are core's |

## Repository files

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `LICENSE` | `LICENSE` | copied unchanged (bootstrap commit) |
| `.gitignore` | - | bootstrap commit, unchanged |
| `.github/workflows/secret-scan.yml` | `.github/workflows/secret-scan.yml` | adapted, identical to `data-platform-core` v0.1.0: the push fallback scans the whole history when there is no parent commit |
| `.gitleaks.toml` | `.gitleaks.toml` | adapted: default rules only, as in `data-platform-core`; the lab's allowlist covers `.env` templates, which this repository does not have |
| `pyproject.toml` | `python/pyproject.toml` | adapted: same Poetry, pytest, Ruff and mypy settings and the same `boto3`, `DataExcept`, `pytest`, `ruff` and `mypy` constraints; new name, the core dependency and the `s3` extra |
| `.github/workflows/ci.yml`, `README.md`, `CHANGELOG.md`, `PROVENANCE.md`, `poetry.lock` | - | new (`ci.yml` and the documents follow `data-platform-core` v0.1.0) |
