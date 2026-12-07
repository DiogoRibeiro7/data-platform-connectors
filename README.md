# data-platform-connectors

Database and storage adapters for the data platform, organised by category (object storage
first; relational, analytical, document, vector and streaming follow). Each connector implements
the protocols of [`data-platform-core`](https://github.com/DiogoRibeiro7/data-platform-core), and
every driver or cloud SDK is an optional extra.

The code was extracted from
[`data-platform-lab`](https://github.com/DiogoRibeiro7/data-platform-lab) without its Git history;
[PROVENANCE.md](PROVENANCE.md) lists the source commit, the original path of every file and what
changed. Its design and the migration it belongs to are described in the
[data-platform-lab architecture records](https://github.com/DiogoRibeiro7/data-platform-lab/tree/main/docs/architecture).

## Import direction

| Package | May import |
|---|---|
| `data-platform-core` | the Python standard library only |
| `data-platform-connectors` (this) | core and DataExcept; each driver only in its own modules, as an optional extra |
| `data-platform-lakehouse` | core, connectors |
| `data-platform-access` | core, connectors, lakehouse |
| `data-platform-pipelines` | core, connectors, lakehouse, access |

Connectors never import a higher platform package (`data_platform_lakehouse`,
`data_platform_access`, `data_platform_pipelines`), the private deployment repository
(`data_platform`) or `data_platform_lab`. Package `__init__` modules import nothing, so importing
a category never loads a driver, and every import is absolute.
[`tests/test_dependency_boundary.py`](tests/test_dependency_boundary.py) parses every module and
fails on any import outside these rules, including imports inside functions, under
`TYPE_CHECKING` and through `importlib`. The package holds no deployment data: no account,
project, bucket or host names.

## Extras

| Extra | Installs | Needed by |
|---|---|---|
| (none) | `data-platform-core`, `DataExcept` | every module imports |
| `s3` | `boto3` | `S3BlobStore.from_boto3`, and so `S3Storage.open` and `ObjectStoreSettings.open` |

DataExcept is a required dependency: its exceptions (`StorageError`, `DependencyError`) are part
of the public API. Without the `s3` extra every module still imports; building an S3 client
raises `dataexcept.DependencyError` ("boto3 is required for the S3 infrastructure adapter").

## Modules

| Module | Contents |
|---|---|
| `data_platform_connectors.object_storage.local` | `normalize_key` (portable, traversal-free object keys) and `LocalBlobStore` (atomic writes); re-exports `BlobStore`, `StoredObject` and `StorageKeyError` from `data_platform_core.storage.store` |
| `data_platform_connectors.object_storage.s3` | `S3BlobStore`, the S3-compatible adapter: key prefixes, paginated listing, streamed reads, bounded retries; `from_boto3` needs the `s3` extra |
| `data_platform_connectors.object_storage.selection` | `S3Storage`, an explicit, credential-free and serialisable S3 location, and its command-line arguments |
| `data_platform_connectors.object_storage.roles` | least-privilege storage roles (`raw-mirror-read`, `curated-read`, `curated-publish`) resolved and validated from canonical setting names, with value-free descriptions |
| `data_platform_connectors.object_storage.r2` | Cloudflare R2 rules: endpoint `https://<account-id>[.<jurisdiction>].r2.cloudflarestorage.com`, bucket, account and key shapes, masked endpoints |

The role catalogue in `roles` still names the lab's curated archive layout (the
`research/curated` key prefix); it may move to the lakehouse package when that is extracted.

## Installation

Releases are annotated Git tags `vX.Y.Z` on `main`; there is no PyPI release
([ADR 0002](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0002-package-distribution.md)).
Depend on a tag, and your lockfile records the resolved commit. The package depends on
`data-platform-core` by Git tag as well, so installing it needs Git and access to GitHub.

Poetry:

```toml
[tool.poetry.dependencies]
data-platform-connectors = { git = "https://github.com/DiogoRibeiro7/data-platform-connectors.git", tag = "v0.1.0" }
# or, with the S3 client:
# data-platform-connectors = { git = "https://github.com/DiogoRibeiro7/data-platform-connectors.git", tag = "v0.1.0", extras = ["s3"] }
```

pip:

```sh
pip install "data-platform-connectors @ git+https://github.com/DiogoRibeiro7/data-platform-connectors.git@v0.1.0"
pip install "data-platform-connectors[s3] @ git+https://github.com/DiogoRibeiro7/data-platform-connectors.git@v0.1.0"
```

Python 3.11 to 3.14.

## Compatibility with data-platform-lab

The extracted modules are copied, not rewritten: their imports now point at
`data_platform_core` and `data_platform_connectors`, so the lab can turn each original module into
a re-export
([ADR 0004](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0004-compatibility-layer.md)).
Module globals that the lab's tests patch, such as `object_storage.s3.import_module`, are kept,
and so is every error message. The storage contract is re-exported from core rather than copied,
so `data_platform_connectors.object_storage.local.StorageKeyError` *is*
`data_platform_core.storage.store.StorageKeyError`.

Object keys, on-disk paths and temporary file names, `S3Storage.to_dict()` (embedded in hashed
job files) and the role descriptions are byte-for-byte those of the lab:
[`tests/test_lab_compatibility.py`](tests/test_lab_compatibility.py) freezes values computed by
running the lab's own code at the source commit. As with core, logger names and the `__module__`
of classes now start with `data_platform_connectors`.

## Development

```sh
poetry sync --all-extras
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy src tests
poetry run pytest -q
```

No test needs credentials or network access: the S3 adapter is tested against an in-memory
client, and the `s3` extra by building (not using) a real boto3 client. CI runs the checks on
Python 3.11 to 3.14 on Linux and on Windows at both ends of that range, builds the wheel and
sdist, and imports every module from the wheel in a clean environment, once without extras and
once with `s3`.

## Licence

MIT, carried over with its copyright notice from `data-platform-lab`; see [LICENSE](LICENSE).
