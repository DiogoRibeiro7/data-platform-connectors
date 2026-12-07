# data-platform-connectors

Database and storage adapters for the data platform, organised by category: object storage,
streaming, relational, document and analytical databases, Google Cloud and vector helpers so far.
Each connector implements the protocols of
[`data-platform-core`](https://github.com/DiogoRibeiro7/data-platform-core), and every driver or
cloud SDK is an optional extra.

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
| `kafka` | `confluent-kafka` 2.15.0 | `KafkaEventBroker` |
| `postgresql` | `psycopg[binary]` 3.x | `PostgresRunStore.connect` |

DataExcept is a required dependency: its exceptions (`StorageError`, `DependencyError`,
`ServiceConnectionError`, `DatabaseConnectionError` and the others the adapters raise) are part
of the public API. Without an extra every module still imports, and only the code that needs the
driver raises `dataexcept.DependencyError`, naming it: "boto3 is required for the S3
infrastructure adapter", "confluent-kafka is required for Kafka broker support" or "psycopg is
required for PostgreSQL metadata storage".

The provider settings modules and `vector` need no extra: they import the standard library and
core only, validate configuration without opening a connection, and never load a driver. The
drivers that use them (PyMySQL, pymongo, DuckDB, the Google client libraries, psycopg) arrive as
extras with the adapters that need them.

## Modules

| Module | Contents |
|---|---|
| `data_platform_connectors.object_storage.local` | `normalize_key` (portable, traversal-free object keys) and `LocalBlobStore` (atomic writes); re-exports `BlobStore`, `StoredObject` and `StorageKeyError` from `data_platform_core.storage.store` |
| `data_platform_connectors.object_storage.s3` | `S3BlobStore`, the S3-compatible adapter: key prefixes, paginated listing, streamed reads, bounded retries; `from_boto3` needs the `s3` extra |
| `data_platform_connectors.object_storage.selection` | `S3Storage`, an explicit, credential-free and serialisable S3 location, and its command-line arguments |
| `data_platform_connectors.object_storage.roles` | least-privilege storage roles (`raw-mirror-read`, `curated-read`, `curated-publish`) resolved and validated from canonical setting names, with value-free descriptions |
| `data_platform_connectors.object_storage.r2` | Cloudflare R2 rules: endpoint `https://<account-id>[.<jurisdiction>].r2.cloudflarestorage.com`, bucket, account and key shapes, masked endpoints |
| `data_platform_connectors.streaming.kafka` | `KafkaEventBroker`, core's `EventBroker` over confluent-kafka: publish with synchronous delivery confirmation, consume one message without auto-commit, acknowledge by committing the next offset; needs the `kafka` extra |
| `data_platform_connectors.relational.tidb.settings` | TiDB Cloud Starter settings: one identity per role (`admin`, `writer`, `reader`) that never falls back to another, mandatory verified TLS for remote hosts, value-free `describe()`; `TIDB_DATABASE` is required unless `DEFAULT_DATABASE` is set (see below) |
| `data_platform_connectors.relational.postgresql.neon` | `neon_connection_urls`: the PostgreSQL URLs (`DATABASE_URL_UNPOOLED`, `DATABASE_URL`) from an explicit Neon-generated dotenv file, with errors that never echo a value |
| `data_platform_connectors.relational.postgresql.run_metadata` | `PostgresRunStore`, core's `RunStore` in PostgreSQL: upserts run snapshots (warnings, errors and extra as JSONB), reads one run or the most recent, and claims a run with a session advisory lock; `connect` needs the `postgresql` extra |
| `data_platform_connectors.document.mongodb.settings` | MongoDB settings: the connection string built at runtime from canonical parts (or a literal or legacy URI that must agree with them), `client_options()` for `pymongo.MongoClient`, and the Atlas Administration API service account |
| `data_platform_connectors.analytical.motherduck.settings` | MotherDuck settings: token-only authentication passed in the DuckDB `config` mapping (never in a URI), `md:` URIs with SaaS mode, the target database and schema, and the token's expiry read locally |
| `data_platform_connectors.google.settings` | Google Cloud identifiers and policy (never credentials): the project, BigQuery (dataset, location, mode, byte ceiling), Firestore, Workload Identity Federation, inactive future services, and credential-like names in `.env.gcp` |
| `data_platform_connectors.vector` | provider-neutral vector helpers: validation, exact cosine and L2 distances, exact k-nearest neighbours, and deterministic synthetic vectors that are exact in float32 |

The role catalogue in `roles` still names the lab's curated archive layout (the
`research/curated` key prefix); it may move to the lakehouse package when that is extracted.

`PostgresRunStore` expects a `pipeline_runs` table keyed by `(pipeline_name, run_id)`, with the
columns it writes plus `recorded_at` and `updated_at`. This package ships no DDL: the schema stays
in `data-platform-lab` (`sql/platform/001_pipeline_runs.sql`), as do the Kafka and PostgreSQL
smoke commands and their local defaults.

The settings modules read the process environment, or the files of
`data_platform_core.config.environment` (in `DPL_ENV_DIR`: `.env`, `.env.<provider>`,
`.env.local`, then the process environment). Their errors are
`data_platform_core.config.errors.ConfigurationError` and name settings, never values.

### TiDB has no default database

In `data-platform-lab`, an unset `TIDB_DATABASE` meant the lab's own database. Here
`relational.tidb.settings.DEFAULT_DATABASE` is `None`, so `resolve_tidb` reports `TIDB_DATABASE`
as missing, in the same `ConfigurationError` as any other missing setting:

```text
TiDB settings for the reader role are incomplete or invalid.; missing: TIDB_DATABASE
```

`DEFAULT_DATABASE` is still a module global that `resolve_tidb` reads on every call, so a
deployment that wants a default sets it once at start-up (the lab will set its own); the default
is validated exactly like a configured name. With the lab's value set, every output is the lab's
own; [`tests/test_lab_compatibility.py`](tests/test_lab_compatibility.py) checks both modes.

## Installation

Releases are annotated Git tags `vX.Y.Z` on `main`; there is no PyPI release
([ADR 0002](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0002-package-distribution.md)).
Depend on a tag, and your lockfile records the resolved commit. The package depends on
`data-platform-core` by Git tag as well, so installing it needs Git and access to GitHub.

Poetry:

```toml
[tool.poetry.dependencies]
data-platform-connectors = { git = "https://github.com/DiogoRibeiro7/data-platform-connectors.git", tag = "v0.1.0" }
# or, with drivers as extras (any of s3, kafka, postgresql):
# data-platform-connectors = { git = "https://github.com/DiogoRibeiro7/data-platform-connectors.git", tag = "v0.1.0", extras = ["s3"] }
```

pip:

```sh
pip install "data-platform-connectors @ git+https://github.com/DiogoRibeiro7/data-platform-connectors.git@v0.1.0"
pip install "data-platform-connectors[s3,postgresql] @ git+https://github.com/DiogoRibeiro7/data-platform-connectors.git@v0.1.0"
```

Python 3.11 to 3.14.

## Compatibility with data-platform-lab

The extracted modules are copied, not rewritten: their imports now point at
`data_platform_core` and `data_platform_connectors`, so the lab can turn each original module into
a re-export
([ADR 0004](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0004-compatibility-layer.md)).
Module globals that the lab's tests patch, such as `object_storage.s3.import_module`,
`streaming.kafka.import_module` and `relational.postgresql.run_metadata.import_module`, are kept,
and so is every error message. The one intended behaviour change is the TiDB default database
([above](#tidb-has-no-default-database)). The storage contract is re-exported from core rather
than copied, so `data_platform_connectors.object_storage.local.StorageKeyError` *is*
`data_platform_core.storage.store.StorageKeyError`; the broker and run-store adapters use core's
`BrokerMessage` and `RunMetadata` directly.

Object keys, on-disk paths and temporary file names, `S3Storage.to_dict()` (embedded in hashed
job files), the role and provider-settings descriptions and errors, the MongoDB and MotherDuck
connection options, Neon URL selection, and the synthetic vectors, distances and neighbour
rankings are byte-for-byte those of the lab, and so are the statements, parameters, JSON column
payloads and advisory-lock keys the run-metadata store sends, and every call the Kafka broker
makes on its client (configuration, produced messages, timeouts and committed offsets):
[`tests/test_lab_compatibility.py`](tests/test_lab_compatibility.py) freezes values computed by
running the lab's own code at the source commit. As with core, logger names and the `__module__`
of classes now start with `data_platform_connectors`.

Two client identifiers still name the lab, because the lab's tests and the metadata already
recorded by MongoDB Atlas and MotherDuck depend on them: the MongoDB `appname` used when
`MONGODB_CLUSTER` is unset, and the MotherDuck `custom_user_agent`, both `data-platform-lab`.
They stay unchanged throughout 0.1.x.

## Development

```sh
poetry sync --all-extras
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy src tests
poetry run pytest -q
```

No test needs credentials, network access or a running service: the S3 adapter is tested
against an in-memory client, and the `s3` extra by building (not using) a real boto3 client; the
Kafka broker against a recording stand-in for confluent-kafka, and the run-metadata store against
a fake connection. With the extras installed, the real drivers are checked offline:
confluent-kafka's factories, and psycopg's binary build rejecting a malformed DSN before it
connects. CI runs the checks on Python 3.11 to 3.14 on Linux and on Windows at both ends of that
range, builds the wheel and sdist, and imports every module from the wheel in a clean
environment, once without extras and once with each of `s3`, `kafka` and `postgresql`.

## Licence

MIT, carried over with its copyright notice from `data-platform-lab`; see [LICENSE](LICENSE).
