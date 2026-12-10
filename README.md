# data-platform-connectors

Database and storage adapters for the data platform, organised by category: object storage,
streaming, relational, document and analytical databases, Google Cloud, a Parquet row reader and
vector helpers so far, plus the provider registry and the vendors' documented free-tier profiles.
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
| `parquet` | `pyarrow` >=17.0.0 | `parquet.read_parquet_rows` (also re-exported by `relational.mysql.publication`) |
| `mysql` | `PyMySQL` 1.x | the connector `relational.mysql.client.pymysql_connector` returns |
| `mongodb` | `pymongo` 4.x | `MongoDocumentStore`, from its first connection, and so the MongoDB capability probes and quota figures that run through it |
| `duckdb` | `duckdb` 2.x, from 2.0.1 | `AnalyticalEngine` sessions: local DuckDB, and MotherDuck through `analytical.motherduck.settings` |
| `motherduck` | `duckdb` and `pyarrow` (>=17.0.0) | as `duckdb`, plus Arrow data: `AnalyticalEngine.arrow`, `.stream` and `.register`, `analytical.motherduck.publication`, and the local-to-remote join probe of `analytical.motherduck.capabilities` |
| `bigquery` | `google-auth` 2.x, `google-cloud-bigquery` 3.x and `pyarrow` (>=17.0.0) | `google.bigquery.default_client`, and `BigQueryAdapter.arrow` (pyarrow); the `google.auth` functions that need google-auth |
| `gcs` | `google-auth` 2.x, `google-cloud-storage` 2.19 to 3.x | `google.storage.default_client`; the `google.auth` functions that need google-auth |
| `pubsub` | `google-auth` 2.x, `google-cloud-pubsub` 2.x | `google.pubsub.default_clients`; the `google.auth` functions that need google-auth |
| `firestore` | `google-auth` 2.x, `google-cloud-firestore` 2.x, from 2.20 | `google.firestore.default_client`, and so a `FirestoreAdapter` that builds its own client; the `google.auth` functions that need google-auth |
| `gcp` | `google-auth`, `google-cloud-bigquery`, `google-cloud-firestore` and `pyarrow` (>=17.0.0), the lab's extra for its two active Google services | everything `bigquery` and `firestore` cover, and so `google.publication` end to end: Firestore for its ledger and pyarrow for `TablePlan.parquet_bytes` |

DataExcept is a required dependency: its exceptions (`StorageError`, `DependencyError`,
`ServiceConnectionError`, `DatabaseConnectionError` and the others the adapters raise) are part
of the public API. Without an extra every module still imports, and only the code that needs the
driver raises `dataexcept.DependencyError`, naming it: "boto3 is required for the S3
infrastructure adapter", "confluent-kafka is required for Kafka broker support" or "psycopg is
required for PostgreSQL metadata storage".

The Parquet reader and the MySQL connector fail as they did in `data-platform-lab` instead:
without pyarrow, `read_parquet_rows` lets the `ModuleNotFoundError` through, and without PyMySQL
the connector raises the client's sanitised `MySQLError`, "connect failed: PyMySQL is not
installed (poetry install --extras tidb)." That message names the lab's extra; here the extra is
`mysql`. Both are kept unchanged so that the lab's behaviour does not change.

The MongoDB store keeps the lab's own error too: without PyMongo, `MongoDocumentStore` raises
its sanitised `MongoStoreError` (a `RuntimeError`, not a `DependencyError`) when it first needs
the driver, "connect failed: PyMongo is not installed (poetry install --extras mongodb)."

The analytical engine keeps the lab's own error too: without DuckDB, opening a session
raises `analytical.engine.AnalyticalError`, "connect failed under the local policy: DuckDB is not
installed (poetry install --extras motherduck, or analytics)." The message is the lab's, unchanged;
`analytics` is a lab extra, and here the extra is `duckdb` or `motherduck`. Building a
publication's Arrow table without pyarrow raises `ModuleNotFoundError`, as in the lab, where
pyarrow is always installed, and so does the capability probes' local-to-remote join (after
`discover` has dropped its probe tables).

The Google modules keep the lab's errors as well: without its client library, an adapter raises
`data_platform_connectors.google.errors.GcpError` with the command that installs it,
"google-cloud-bigquery is not installed (poetry install --extras bigquery)", and likewise for
`firestore`, `gcs` and `pubsub`. A missing google-auth reads "google-auth is not installed
(poetry install --extras gcp)": the message is the lab's, and names the `gcp` extra, which
installs google-auth with BigQuery, Firestore and pyarrow; each of `bigquery`, `firestore`, `gcs`
and `pubsub` installs google-auth too. Unlike the lab's, the `bigquery` extra also installs
pyarrow, which `BigQueryAdapter.arrow` needs: the lab always has pyarrow through pyiceberg, and
google-cloud-bigquery lists it only under its own `pandas` and `bqstorage` extras. Without
pyarrow, `TablePlan.parquet_bytes` lets the `ModuleNotFoundError` through, as in the lab.

The provider settings modules, `vector`, the `providers` modules, `relational.mysql.types` and
`document.publication` need no extra: they import the standard library and core only, validate
configuration without opening a connection, and never load a driver. Neither does the Atlas
Administration API client (`document.mongodb.atlas`), which speaks HTTPS through `urllib`, nor
the capability probes and quota figures (`document.mongodb.capabilities`,
`document.mongodb.quota`), which reach PyMongo only through the `MongoDocumentStore` they are
given.
`relational.mysql.publication` needs none to plan, verify or publish through a client: PyMySQL
is loaded only when its connector connects, and pyarrow only when Parquet is read. Likewise,
`analytical.motherduck.publication` plans without an extra and loads pyarrow only to build a
plan's Arrow table, `analytical.motherduck.capabilities` loads it only in its join probe, and
`AnalyticalEngine` loads DuckDB only when a session first connects.
`google.errors` needs no extra either, and `google.project` none of its own: it sends its
requests through the transport it is given, which `google.auth.session_transport` builds with
google-auth. The Google adapters load their client library only when they first build a client.
`google.capabilities` and `google.quota` need no extra of their own either: they reach BigQuery,
Firestore and Cloud Monitoring only through the adapters and the transport they are given, and
`google.publication` plans without an extra and loads pyarrow only to write a plan's Parquet.

The TiDB modules (`relational.tidb.vector`, `.identities`, `.capabilities` and `.quota`) need no
extra of their own and import no driver: they work through the `MySQLClient` they are given, so
only connecting needs the `mysql` extra. Building SQL, generating a password or describing a
report needs none.

The `cli` modules need no extra either, and the package installs no console script: each CLI is a
plain `main(argv, environ=...)` that a deployment's own command line calls. `cli.tidb` connects
through `relational.mysql.client`, so only its connecting commands need `mysql`.
`cli.motherduck` imports no driver either: it reaches DuckDB only through `analytical.engine`, and
pyarrow only through the engine and `analytical.motherduck.publication`. Its `check` and a
`publish` preview need no extra, and the `motherduck` extra covers every other command.

`cli.mongodb` connects through `document.mongodb.store`, so only the commands that open a
database (`connect`, `capabilities`, `inspect`, `quota`, `publish --apply` and `reconcile`) need
`mongodb`. `check` and a publication's preview need no extra, and `tier` and `access` reach the
Atlas Administration API through `urllib`.

`cli.google` and `cli.google_runtime` import no Google library either: they reach google-auth,
google-cloud-bigquery, google-cloud-firestore and pyarrow only through the `google` modules,
which load each one when a command first needs it. `gcp check` and a publication plan (`publish`
without `--apply`) need no extra; without google-auth, every command that loads credentials
exits 3 with the lab's sanitised error, "load credentials failed: google-auth is not installed
(poetry install --extras gcp).", and the `gcp` extra installs everything the three commands use.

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
| `data_platform_connectors.relational.mysql.client` | `MySQLClient`, a small pooled client for MySQL-protocol databases (TiDB, MySQL): explicit transactions, parameters only, value-free `MySQLError`s with an error number and a fixed category, a read-only statement check, bounded batch inserts and introspection; `pymysql_connector` builds the PyMySQL connector from TiDB settings (verified TLS, timeouts, session limits) and needs the `mysql` extra |
| `data_platform_connectors.relational.mysql.types` | the platform's logical column types as MySQL/TiDB column types (a bounded `VARCHAR` for key columns), and server column types reduced to families |
| `data_platform_connectors.relational.mysql.publication` | idempotent publication of one verified table: content-addressed, never-replaced tables `<name>__<parquet sha256[:12]>` (then `_r2` to `_r9`), the `dpl_publications` acceptance ledger, schema, row-count and content-hash gates read back by a separate identity, and `MySQLSink` and `MySQLVerifier` over writer and read-only clients; re-exports core's `SourceTable`, `PublicationError` and `canonical_sha256`, and `read_parquet_rows` |
| `data_platform_connectors.relational.tidb.vector` | TiDB vector SQL: `VECTOR` literals (`vector_literal`, `parse_vector`), float32 rounding as TiDB stores it, the `VECTOR(<dimensions>)` column type, and the distance, k-nearest-neighbour and HNSW vector-index statements (`VEC_COSINE_DISTANCE`, `VEC_L2_DISTANCE`); re-exports the provider-neutral helpers of `data_platform_connectors.vector` unchanged |
| `data_platform_connectors.relational.tidb.identities` | `provision`: the writer and reader identities, `<prefix>.dpl_writer` and `<prefix>.dpl_reader`, created by the administrator with locally generated passwords (`secrets`) that are written to the settings file before the user exists and never printed, and privileges on one database only (writer `SELECT, INSERT, CREATE, ALTER, INDEX`, reader `SELECT`); value-free outcomes and refusals, `generate_password` and `granted_privileges` |
| `data_platform_connectors.relational.tidb.capabilities` | capability probes over a reader and a writer client (relational SQL, a write the server refuses the reader, JSON, vector functions, storage, search and index, transactions, full-text search and TiFlash) on permanent `dpl_probe_*` tables, `discover`, and `CapabilityReport`, which keeps each capability's documented evidence apart from what the probes observed; `describe()` looks `tidb-starter` up in the provider registry ([below](#tidb-capability-reports-need-a-registered-provider)) |
| `data_platform_connectors.relational.tidb.quota` | `measure`: the free-tier figures SQL can see (row-storage and columnar-storage estimates, visible connections), each a core `Measurement` with its basis, and request units reported as unknown |
| `data_platform_connectors.cli.support` | the provider CLIs' shared pieces: the exit codes (`EXIT_CONFIGURATION` 2, `EXIT_DATABASE` 3, `EXIT_REJECTED` 4), `emit` (one JSON document, optionally kept in a file), `add_pin_arguments` (exact catalogue and Parquet pins, whose default `--cache-root` is `DEFAULT_CACHE`, [below](#the-cli-source-cache-has-a-neutral-default)), `install_source_resolver` and `pinned_source`, which resolves pins through the resolver a deployment installs, and `is_large` |
| `data_platform_connectors.cli.config` | the configuration CLI, `main(argv, environ=...)`: `files`, `check` (a storage role or named settings, never a value), `roles`, and `providers` and `quota` over the provider registry ([below](#the-configuration-and-tidb-clis-read-the-provider-registry)) |
| `data_platform_connectors.cli.tidb` | the TiDB CLI, `main(argv, environ=...)`: `check`, `connect`, `identities`, `capabilities`, `publish`, `verify`, `tiflash` and `quota`, each printing one value-free JSON document, with the administrator refused in GitHub Actions and exact pins resolved through `cli.support` |
| `data_platform_connectors.cli.mongodb` | the MongoDB CLI, `main(argv, environ=..., driver=..., transport=...)`: `check`, `connect`, `tier`, `access` (one temporary access-list entry for one public address), `capabilities`, `inspect`, `quota`, `publish` and `reconcile`, each printing one value-free JSON document; hosted writes need the Free tier read through the Atlas Administration API and pass a quota gate, and exact pins are resolved through `cli.support` ([below](#the-mongodb-cli-reads-the-provider-registry)) |
| `data_platform_connectors.cli.google` | the Google Cloud CLIs, `gcp_main` (`check`, `auth`, `health`, `capabilities`, `quota`), `bigquery_main` (`inspect`, `query-plan`, `query`, `publish`, `verify`, `publications`) and `firestore_main` (`inspect`, `query`, `publish`, `verify`), each `(argv, environ=..., hooks=...)` and printing one JSON document that never holds a token or a credential file; and `quota_gate`, the publications' quota gate, which refuses while a required figure is unmeasured or the gate stops the write |
| `data_platform_connectors.cli.google_runtime` | what the three Google CLIs share: `Hooks` (every Google touchpoint, injectable), `Session` (Application Default Credentials under the credential policy, the billing state read once and enforced before any adapter opens, and the BigQuery and Firestore adapters), and `run` and `fail`, which map failures to sanitised JSON and the exit codes 2, 3 and 4 and close every session |
| `data_platform_connectors.relational.postgresql.neon` | `neon_connection_urls`: the PostgreSQL URLs (`DATABASE_URL_UNPOOLED`, `DATABASE_URL`) from an explicit Neon-generated dotenv file, with errors that never echo a value |
| `data_platform_connectors.relational.postgresql.run_metadata` | `PostgresRunStore`, core's `RunStore` in PostgreSQL: upserts run snapshots (warnings, errors and extra as JSONB), reads one run or the most recent, and claims a run with a session advisory lock; `connect` needs the `postgresql` extra |
| `data_platform_connectors.document.mongodb.settings` | MongoDB settings: the connection string built at runtime from canonical parts (or a literal or legacy URI that must agree with them), `client_options()` for `pymongo.MongoClient`, and the Atlas Administration API service account |
| `data_platform_connectors.document.publication` | store-independent publication of one pinned table: `DocumentPlan` (the content-addressed collection `<name>__<Parquet SHA-256[:12]>`, documents built by core's `DocumentContract`, a canonical content hash), `publish` (idempotent upserts, verified through a separate reader, then recorded in the `dpl_publications` ledger, or reused), `verify`, the `DocumentSink` protocol, and `LEDGER` and `Document` for other document stores |
| `data_platform_connectors.document.mongodb.store` | `MongoDocumentStore`, a `DocumentSink` over one MongoDB database through PyMongo (`mongodb` extra, loaded on first use): `$jsonSchema` validators, unordered bulk upserts, the ledger, server facts and read-only inspection; every driver error becomes a `MongoStoreError` with a fixed category and the server's numeric code only |
| `data_platform_connectors.document.mongodb.atlas` | `AtlasApi`, a minimal Atlas Administration API client (service-account token, cluster tier, access-list counts, one temporary, self-expiring access entry), `parse_cluster`, `runner_address` and `require_free_tier`; its errors carry the HTTP status and Atlas's `errorCode` only |
| `data_platform_connectors.document.mongodb.capabilities` | capability discovery for MongoDB: probes for CRUD, `$jsonSchema` validation, aggregation, transactions, change streams, text indexes, vector storage, exact similarity in an aggregation pipeline and, opt-in (`search=True`), Atlas Search and Atlas Vector Search; `discover` runs them in `dpl_probe_*` collections and drops those (and their search indexes) at the end; `CapabilityReport` keeps a probe's outcome apart from the registered provider's documented evidence; `search_index_total` counts the Atlas Search indexes the login can list |
| `data_platform_connectors.document.mongodb.quota` | `measure`: the free-tier consumption a database login can observe, as core `Measurement`s with their basis (storage *estimated* from `dbStats`; databases, collections and search indexes *measured* with a cluster-wide role, otherwise a *lower bound*; connections, operations and transfer *unknown*, never zero) |
| `data_platform_connectors.analytical.motherduck.settings` | MotherDuck settings: token-only authentication passed in the DuckDB `config` mapping (never in a URI), `md:` URIs with SaaS mode, the target database and schema, and the token's expiry read locally |
| `data_platform_connectors.analytical.engine` | `AnalyticalEngine`, one query interface over local DuckDB and MotherDuck under exactly one explicit policy (`local`, the default, `remote` or `hybrid`) and never a fallback. The local policy refuses any statement or string parameter that names `md:` or the MotherDuck extension, turns extension auto-loading and auto-installing off, refuses community extensions and locks its configuration; remote sessions use SaaS mode (no local files or extensions) and cannot register local data; read-only sessions accept one `SELECT`, as typed by DuckDB's parser. Errors keep a fixed category and the DuckDB exception class, never the message; `explain` reads MotherDuck's `(L)`/`(R)` operator markers. Needs the `duckdb` extra |
| `data_platform_connectors.analytical.motherduck.account` | the account behind a MotherDuck token (organisation match, plan, region; no user or organisation IDs), read in a hybrid session, and `require_account`, which refuses a token for another account, and hosted writes on any plan but Lite |
| `data_platform_connectors.analytical.motherduck.publication` | reconciled publication of one pinned table: a content-addressed `<table>__<Parquet SHA-256[:12]>` table created by one `CREATE TABLE ... AS SELECT` with explicit casts, reconciled in a separate session (schema, row count, key uniqueness, column profile, content SHA-256), then accepted in the `dpl_publications` ledger, with `published`, `reused` or `recovered` receipts; `latest_accepted` and `ledger_rows` read the ledger. The Arrow table needs the `motherduck` extra |
| `data_platform_connectors.analytical.motherduck.capabilities` | `discover`, which probes one MotherDuck database through a remote and a hybrid engine (the server catalogue, the local policy's guard and SaaS-mode isolation, a JSON column, rollback and commit, a grouped aggregate, a local Arrow table joined to a remote table, `DOUBLE[]` vectors and `array_cosine_similarity`), records each probe as `verified` or `failed` with a value-free detail, and drops its `dpl_probe_*` tables; `Probes`, `ProbeResult` and `CapabilityReport`, whose `describe()` sets each outcome beside the registered provider's documented evidence ([below](#motherduck-capability-reports-need-a-registered-provider)); `VECTOR_SEED`, the seed of the probe vectors ([below](#motherduck-probe-vectors-have-a-neutral-seed)). The join probe needs the `motherduck` extra |
| `data_platform_connectors.analytical.motherduck.quota` | `measure`: the storage (a lower bound, over the databases this login owns) and compute (estimated) figures SQL exposes, as core `Measurement`s, with users and service accounts unknown and any figure that cannot be read unknown, never zero; `activity`: this month's query count, execution time and transfer, observed, not metered |
| `data_platform_connectors.cli.motherduck` | the MotherDuck CLI, `main(argv, environ=..., engines=...)`: `check`, `connect`, `capabilities`, `inspect`, `quota`, `publish` (a preview, or `--apply`), `reconcile`, `compare` and `query` (one read-only `SELECT` under an explicit policy, over exact pins or an accepted table if asked), each printing one JSON document and never the token, with exact pins resolved through `cli.support`; `query --parquet-out` writes through the exporter a deployment installs with `install_parquet_exporter` |
| `data_platform_connectors.google.settings` | Google Cloud identifiers and policy (never credentials): the project, BigQuery (dataset, location, mode, byte ceiling), Firestore, Workload Identity Federation, inactive future services, and credential-like names in `.env.gcp` |
| `data_platform_connectors.google.errors` | `GcpError` and `GcpPolicyError`; `sanitise`, `from_http` and `guard` turn any Google failure into an operation, a fixed category, the HTTP status and Google's reason code, never the original message; needs no Google library |
| `data_platform_connectors.google.auth` | Application Default Credentials: `load_credentials` (refuses service account key files), `classify`, `verify` (reports a refresh and the token's lifetime, never the token) and `session_transport`; needs google-auth |
| `data_platform_connectors.google.project` | project identity and billing state through the Resource Manager and Cloud Billing REST APIs: `read_project`, `read_billing` and `enforce_billing` ([below](#google-cloud-billing-stays-disabled)) |
| `data_platform_connectors.google.bigquery` | `BigQueryAdapter`: explicit project, dataset and location, Sandbox refusals before any request, a free dry run before every query, read-only callers limited to `SELECT`, a byte ceiling checked on the estimate and sent as `maximum_bytes_billed`, bound parameters and labelled jobs; `default_client` needs the `bigquery` extra, which also brings the pyarrow that `arrow` needs |
| `data_platform_connectors.google.storage` | `GcsBlobStore`, core's `BlobStore` over one Cloud Storage bucket, and `open_store`, which refuses while the provider is inactive; `default_client` needs the `gcs` extra |
| `data_platform_connectors.google.pubsub` | `PubSubEventBroker`, core's `EventBroker` over existing Pub/Sub topics and subscriptions (a message key travels as the `dpl_key` attribute), and `open_broker`, which refuses while the provider is inactive; `default_clients` needs the `pubsub` extra |
| `data_platform_connectors.google.firestore` | `FirestoreAdapter`, a `DocumentSink` over one Firestore Native database: document IDs that are the SHA-256 of the key-derived `_id`, Firestore's size and nesting limits checked before a write, the collection's contract recorded in `dpl_contracts` and enforced by the client, idempotent `set` writes in atomic batches (`PartialWriteError` counts what committed), bounded queries with cursor pages, aggregations, transactions, and the database's metadata from the Admin API; `default_client` needs the `firestore` extra |
| `data_platform_connectors.google.publication` | one pinned Parquet table published to BigQuery: `TablePlan` (the table `<name>__<Parquet SHA-256[:12]>`, its schema, labels and JSON description), `publish` (one `WRITE_EMPTY` load job, verified through a separate client, labelled, and accepted once in Firestore's `dpl_bigquery_publications`; an expired table is never recreated), `reverify` and `ledger_entries`. The Parquet needs pyarrow |
| `data_platform_connectors.google.capabilities` | `bigquery_probes` (queries on literals and metadata only) and `firestore_probes` (read-only, or with `write_probes` three documents written, paged, incremented in transactions and deleted), each probe `verified`, `refused`, `failed` or `skipped`; `CapabilityReport`, whose `describe()` sets each outcome beside the registered providers' documented evidence ([below](#google-capability-reports-need-registered-providers)) |
| `data_platform_connectors.google.quota` | `bigquery_measurements` (lifetime storage and this month's billed bytes from metadata calls) and `firestore_measurements` (daily operations and storage from Cloud Monitoring, storage estimated from the platform's own documents when Monitoring requires billing), as core `Measurement`s with their basis, a figure that cannot be read unknown, never zero; `projected` adds a planned figure |
| `data_platform_connectors.parquet` | `read_parquet_rows`: every row of one Parquet file in the column order of a table contract, refusing other column names, another row count and non-finite numbers with core's `PublicationError`; needs the `parquet` extra |
| `data_platform_connectors.vector` | provider-neutral vector helpers: validation, exact cosine and L2 distances, exact k-nearest neighbours, and deterministic synthetic vectors that are exact in float32 |
| `data_platform_connectors.providers.registry` | the provider registry a deployment fills: `install_providers`, the `REGISTRATIONS` extension point, the live read-only `PROVIDERS` view, the `registry()` snapshot, and `provider`, `providers_for` and `assess` ([below](#provider-registry)) |
| `data_platform_connectors.providers.documented` | the vendors' documented free-tier profiles (`PROFILES`), public facts only, and `drift`, which lists where a deployment's provider departs from its profile |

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

### Google Cloud billing stays disabled

The Google modules keep the lab's zero-cost policy. `project.read_billing` reads the project's
actual billing state, and `project.enforce_billing` stops every hosted operation when billing is
enabled while `GCP_ALLOW_BILLING` is false, and refuses hosted writes, with a warning for reads,
while the state is unknown; nothing here changes billing settings. Cloud Storage and Pub/Sub need
billing, so they stay inactive: `storage.open_store` and `pubsub.open_broker` refuse while
`GCS_BUCKET` or `PUBSUB_TOPIC` is empty, and their adapters are exercised only against fakes. No
module creates a bucket, a topic or a subscription.

### MongoDB probe vectors have a neutral seed

In `data-platform-lab`, the capability probes seeded their synthetic vectors with the name of the
lab's own Atlas cluster. Here the seed is `document.mongodb.capabilities.VECTOR_SEED`,
`"dpl-probe"` by default: a module global read on every call, so a deployment that wants its
own vectors sets it once at start-up (the lab will set its own). The seed changes the vectors
the probes write and query, and so the documents and queries they send, and can change the
overlap with exact search that the Vector Search probe reports; in the frozen scenarios no
probe passes, fails or is skipped differently. With the lab's seed set, every call and outcome
is the lab's own;
[`tests/test_lab_compatibility_mongodb.py`](tests/test_lab_compatibility_mongodb.py) checks
both seeds.

### MotherDuck probe vectors have a neutral seed

In `data-platform-lab`, the capability probes seeded their synthetic vectors with
`dpl-motherduck`, which names the lab's deployment. Here the vector probes store and rank
`vector.synthetic_vectors(64, 8, seed=VECTOR_SEED)`, where
`analytical.motherduck.capabilities.VECTOR_SEED` is `"dpl-probe"` by default: a module global
read on every run, so a deployment that wants its own vectors sets it once at start-up (the lab
will set `dpl-motherduck`, as it sets the TiDB `DEFAULT_DATABASE`). The seed changes only the
vectors the probes insert and the query vector they rank by; in the frozen vector scenarios
every probe passes or fails as with the lab's seed. With the lab's seed set, every statement
and outcome is the lab's own;
[`tests/test_lab_compatibility_motherduck.py`](tests/test_lab_compatibility_motherduck.py)
checks both seeds.

### The CLI source cache has a neutral default

In `data-platform-lab`, the default `--cache-root` of the publishing commands was the lab's
research cache, `~/.cache/data-platform-lab/research`. Here `cli.support.DEFAULT_CACHE` is
`~/.cache/data-platform-connectors/sources`. It is a module global that `add_pin_arguments` reads
every time it adds the pin arguments, so a deployment whose resolver keeps its own cache sets it
once at start-up (the lab will set its own). The CLIs only pass the path on to the installed
resolver, which is what reads the cache. With the lab's value set, every output is the lab's own;
[`tests/test_lab_compatibility_cli_tidb.py`](tests/test_lab_compatibility_cli_tidb.py) runs in
that mode.

`cli.motherduck` reads it in the same way: its `publish`, `reconcile` and `compare` take their
pins from `add_pin_arguments`, and the default of its `query --cache-root` is
`cli.support.DEFAULT_CACHE` as it stands when `main` builds the parser. The lab's
`motherduck/cli.py` imported the value once, so a value set afterwards never reached `query`;
with the lab's value set at start-up, both give the lab's default.
[`tests/test_lab_compatibility_cli_motherduck.py`](tests/test_lab_compatibility_cli_motherduck.py)
runs in that mode too.

## Provider registry

`data_platform_core.config.providers` is the provider model: capabilities, evidence, quotas,
measurements and the threshold policy. This package holds the registry that reads it and the
vendors' public facts, but no deployment's providers.

`providers.registry` starts empty. A deployment registers its own `Provider` instances, keyed by
provider ID, with `install_providers`, normally from a loader of the `REGISTRATIONS` extension
point that its composition root adds, so that no lookup depends on which module was imported
first:

```python
from data_platform_connectors.providers import registry


def _register_providers() -> None:
    from example_deployment import providers  # PROVIDERS: {provider_id: Provider}

    registry.install_providers(providers.PROVIDERS)


registry.REGISTRATIONS.add_loader(_register_providers)
```

Every lookup runs the pending loaders first: reading `PROVIDERS`, a live read-only view of the
registry, and calling `registry()`, a read-only snapshot, `provider`, `providers_for` and
`assess`. Providers keep the order in which they were first registered, and reports and
assessments follow it. Registering an equal provider again does nothing, so a loader may run more
than once; a different provider under a registered ID, or a key that is not its provider's ID,
raises `data_platform_core.config.extensions.RegistryError` and registers nothing.

`providers.documented.PROFILES` holds one profile per documented vendor plan: `cloudflare-r2`
(R2 free tier), `neon` (Free), `tidb-starter` (TiDB Cloud Starter), `mongodb-atlas` (M0),
`motherduck` (Lite), `bigquery` (BigQuery Sandbox) and `firestore` (free quota, Standard
edition). A profile is a `Provider` with public vendor facts only; importing the module
registers nothing, and a profile registered as it is offers no capability, because it is
inactive. A deployment may build its providers from profiles with `dataclasses.replace`, and
`drift(provider)` lists where one departs from its profile:

| Field | In a documented profile | In a deployment's provider |
|---|---|---|
| `provider_id`, `supplier`, `category`, `engine` | the vendor's | the same |
| `service`, `plan` | the vendor's service and plan | the same, optionally followed by a space and its own resources or conditions |
| `capabilities` | `documented`, or `unsupported` where the vendor documents a capability as unavailable on the plan | the same, except that its own probes may raise `documented` to `verified` |
| `quotas` | the documented free-tier limits, each with its source and any note | the same |
| `docs` | the vendor's main free-tier page | its own documentation |
| `env_file`, `spending_guard`, `auth`, `credential_references` | empty | its own |
| `status` | `inactive`: documentation that nothing has contacted | its own |

Free tiers change: every quota names the page it comes from, and the figures are those that
`data-platform-lab` recorded at the source commit.

## Installation

Releases are annotated Git tags `vX.Y.Z` on `main`; there is no PyPI release
([ADR 0002](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0002-package-distribution.md)).
Depend on a tag, and your lockfile records the resolved commit. The package depends on
`data-platform-core` by Git tag as well, so installing it needs Git and access to GitHub.

Poetry:

```toml
[tool.poetry.dependencies]
data-platform-connectors = { git = "https://github.com/DiogoRibeiro7/data-platform-connectors.git", tag = "v0.2.0" }
# or, with drivers as extras (any of s3, kafka, postgresql, parquet, mysql, mongodb, duckdb,
# motherduck, bigquery, firestore, gcp, gcs, pubsub):
# data-platform-connectors = { git = "https://github.com/DiogoRibeiro7/data-platform-connectors.git", tag = "v0.2.0", extras = ["s3"] }
```

pip:

```sh
pip install "data-platform-connectors @ git+https://github.com/DiogoRibeiro7/data-platform-connectors.git@v0.2.0"
pip install "data-platform-connectors[s3,postgresql] @ git+https://github.com/DiogoRibeiro7/data-platform-connectors.git@v0.2.0"
```

Python 3.11 to 3.14.

## Compatibility with data-platform-lab

The extracted modules are copied, not rewritten: their imports now point at
`data_platform_core` and `data_platform_connectors`, so the lab can turn each original module into
a re-export
([ADR 0004](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0004-compatibility-layer.md)).
Module globals that the lab's tests patch, such as `object_storage.s3.import_module`,
`streaming.kafka.import_module`, `relational.postgresql.run_metadata.import_module`,
`relational.mysql.client.import_module`, `parquet.import_module`,
`document.mongodb.store.import_module` and `document.mongodb.atlas.urlopen`, are kept, and so
is every error message. The intended behaviour changes are the TiDB default database
([above](#tidb-has-no-default-database)), the seeds of the MongoDB and MotherDuck probe
vectors ([above](#mongodb-probe-vectors-have-a-neutral-seed) and
[above](#motherduck-probe-vectors-have-a-neutral-seed)) and the CLIs' default source cache
([above](#the-cli-source-cache-has-a-neutral-default)). The storage contract is re-exported from
core rather than copied, so `data_platform_connectors.object_storage.local.StorageKeyError` *is*
`data_platform_core.storage.store.StorageKeyError`; the broker and run-store adapters use core's
`BrokerMessage` and `RunMetadata` directly, and the MySQL publication, the Parquet reader and
document publication core's table contract (`data_platform_core.tables`), so their
`PublicationError` *is* core's; document publication also uses core's `DocumentContract`
(`data_platform_core.documents.contracts`).

Object keys, on-disk paths and temporary file names, `S3Storage.to_dict()` (embedded in hashed
job files), the role and provider-settings descriptions and errors, the MongoDB and MotherDuck
connection options, Neon URL selection, and the synthetic vectors, distances and neighbour
rankings are byte-for-byte those of the lab, and so are the statements, parameters, JSON column
payloads and advisory-lock keys the run-metadata store sends, every call the Kafka broker
makes on its client (configuration, produced messages, timeouts and committed offsets), the
MySQL column types, the arguments `pymysql.connect` receives, every statement, parameter and
sanitised error of the MySQL client, the publication's table and ledger names, DDL, content
hashes and receipts, and the rows `read_parquet_rows` returns:
[`tests/test_lab_compatibility.py`](tests/test_lab_compatibility.py) freezes values computed by
running the lab's own code at the source commit. As with core, logger names and the `__module__`
of classes now start with `data_platform_connectors`.

Document publication's collection names, document identifiers, content hashes and
`dpl_publications` ledger entries, every call `MongoDocumentStore` makes on PyMongo (client
arguments, filters, replacement documents, validators and options) and every request
`AtlasApi` sends (method, URL, headers, body and timeout) are the lab's bytes too, with every
outcome and error message:
[`tests/test_lab_compatibility_documents.py`](tests/test_lab_compatibility_documents.py)
freezes them the same way.

Every command the MongoDB capability probes send through the store (documents, validators,
pipelines, sessions, change-stream options, text, Atlas Search and Atlas Vector Search index
definitions and queries), the cleanup that follows, the capability reports, the quota
`Measurement`s and `search_index_total` are the lab's bytes as well, for results that pass, fail
or are skipped:
[`tests/test_lab_compatibility_mongodb.py`](tests/test_lab_compatibility_mongodb.py) freezes
them with the lab's vector seed set, and the vector scenarios again with the default seed. The
probes keep the lab's collection and index names (`dpl_probe_*`).

The provider registry's `provider`, `providers_for` and `assess` are the lab's, unchanged; they
read the registry instead of a module-level dictionary. With the same providers registered, the
provider report, the capability listings, the lookups and every quota assessment or error are the
lab's bytes, whether the providers are installed directly or by a loader; and the documented
profiles reproduce the public facts and the assessments of the lab's own registry. The rest of
that registry (its services and plans as deployed, settings files, spending guards, statuses and
setting names) describes the lab's deployment and stays there.

Four identifiers still name the lab, because the lab's tests and the metadata already recorded
by MongoDB Atlas, MotherDuck, TiDB and BigQuery depend on them: the MongoDB `appname` used when
`MONGODB_CLUSTER` is unset, the MotherDuck `custom_user_agent`, the PyMySQL `program_name` and
the `dpl` label of every BigQuery job, all `data-platform-lab`, and are kept unchanged. Two
messages name lab commands for
the same reason: the missing-PyMySQL error above, and the publication's refusal when every
attempt name holds an incomplete table, which asks an administrator to remove the orphans
"(tidb cleanup)".

The comment on the Atlas access-list entry that `AtlasApi.grant` adds,
`data-platform-lab CI runner (temporary)`, is kept unchanged too: it labels the temporary
entries the lab's CI adds, and keeps the request the lab's bytes. It is the module global
`document.mongodb.atlas.COMMENT`, read on every call, so a deployment can set its own.
`document.mongodb.capabilities.VECTOR_SEED` and `analytical.motherduck.capabilities.VECTOR_SEED`
are such globals too.

The analytical engine and the MotherDuck account and publication modules are copied the same
way, with `SourceTable`, `PublicationError` and `Rejected` taken from core
(`data_platform_core.tables` and `data_platform_core.errors`). The module globals the lab's tests
patch (`analytical.engine._duckdb` and `analytical.engine.import_module`, and
`analytical.motherduck.publication.import_module`) are kept, and so are the `Policy` type, the
local policy's guards, the connection configuration, every error message, the content-addressed
table names, the ledger name and DDL, every statement with its parameters, and the receipts and
account reports: [`tests/test_lab_compatibility_analytical.py`](tests/test_lab_compatibility_analytical.py)
freezes them from the lab's own code at the source commit, with DuckDB and pyarrow replaced by
recording stand-ins.

The MotherDuck capability probes and quota figures (`analytical.motherduck.capabilities` and
`.quota`) are copied the same way, with core's provider model and the registry's `provider`.
Their module constants (`PROBE_TABLES`, the probe sizes and the quota SQL), the probe names,
tables and file name (`dpl_probe_*`, `__dpl_local_ids`, `dpl-saas-mode-probe.csv`), every
statement with its parameters, the cleanup, the reports, every error message and the quota
`Measurement`s are kept, and with the lab's seed set they are the lab's bytes:
[`tests/test_lab_compatibility_motherduck.py`](tests/test_lab_compatibility_motherduck.py)
freezes them from the lab's own code at the source commit, against a recording engine with
scripted faults, with the registry holding the documented profile, a deployment's verified
provider, nothing, or another provider only. The lab's Parquet export of query results
(`analytical/export.py`) stays in the lab.

The MotherDuck CLI (`cli.motherduck`) is the lab's `motherduck/cli.py`, with only its imports and
the default of `query --cache-root` ([above](#the-cli-source-cache-has-a-neutral-default))
changed. It stays plain functions, `main(argv, environ=..., engines=...)`, `default_engines`,
`export_parquet` and the command functions, and this package installs no console script: the
lab's `data-platform-lab motherduck` keeps calling it. Its module globals (`pinned_source`, which
the lab's tests patch, and `_exporter`, which `install_parquet_exporter` sets) stay module
globals with the same names. The verified Parquet export stays in the lab, whose entry point
installs it; with no exporter installed, `query --parquet-out` raises the lab's `RuntimeError`.
The `prog` string, every help text, message, warning, refusal and sanitised error, the exit
codes, the JSON the commands print and write, and every statement the commands send through the
engine are the lab's bytes:
[`tests/test_lab_compatibility_cli_motherduck.py`](tests/test_lab_compatibility_cli_motherduck.py)
freezes them in 90 cases, run against one in-memory DuckDB database behind recording stand-ins
for MotherDuck's connections, from the same commit and on Python 3.11 to 3.14; only argparse's
own usage wrapping and choice quoting are normalised, and the probe vectors come from a neutral
seed. For the same reason the strings that name the lab are kept: the `prog` string
`data-platform-lab motherduck`, the error without an exporter ("the data-platform-lab entry point
installs one") and the token warning, which points to the lab's `docs/motherduck.md`.

The Google Cloud modules (`google.errors`, `.auth`, `.project`, `.bigquery`, `.storage` and
`.pubsub`) are copied the same way. Their `import_module` globals (in `google.auth`,
`google.bigquery`, `google.storage` and `google.pubsub`) are kept, and so are their request
shapes, error messages and sanitisation; the client libraries are still imported on first use.
[`tests/test_lab_compatibility_google.py`](tests/test_lab_compatibility_google.py) freezes every
call they make on recording stand-ins for the Google libraries and REST transports, with every
outcome: the sanitised errors, credential classification, the Resource Manager and Billing
requests and the billing decision when billing is enabled, disabled or unknown, BigQuery job
configurations, labels, dataset and table reports and results, Cloud Storage object names and
metadata, and the Pub/Sub messages with their `dpl_key` attribute. With google-cloud-bigquery
installed it also compares the JSON that the real `QueryJobConfig` and `LoadJobConfig` send.
Three Google messages keep the lab's wording: a missing google-auth names the lab's `gcp` extra
([above](#extras)), and the refusals of the inactive Cloud Storage and Pub/Sub adapters point to
`docs/google-cloud.md`, the lab's owner documentation.

The Firestore adapter, BigQuery publication, capability probes and quota figures
(`google.firestore`, `.publication`, `.capabilities` and `.quota`) are copied the same way, with
`SourceTable`, `PublicationError`, `canonical_sha256` and the provider model from core and
`provider` from the registry. Their module globals (`google.firestore.import_module` and `time`,
`google.publication.import_module`, `google.capabilities.time` and `uuid`, and
`google.quota.ZoneInfo`) are kept, and so are the document IDs and size rules, every Firestore
request and its contract and ledger documents, the BigQuery load job, verification queries,
labels and JSON description, the plans, receipts and refusals, the probe queries and documents,
the reports, the Monitoring requests and the quota `Measurement`s:
[`tests/test_lab_compatibility_google_publication.py`](tests/test_lab_compatibility_google_publication.py)
freezes them from the lab's own code at the source commit, against recording stand-ins for
google-cloud-firestore, google-cloud-bigquery, pyarrow and the REST transport, with the
registry holding the documented profiles, a deployment's verified providers, one of them or
nothing, and the gate's decision over the measured figures. Three more values name the lab and
are kept for the same reason as the identifiers below: the `enforced_by` field of every
Firestore contract document and the `publisher` of every BigQuery table description, both
`data-platform-lab`, and the text the full-text search probe searches, `'data platform lab'`.
A skipped Firestore write probe still reads "needs --write-probes", an option of the lab's
`gcp capabilities` command. `firestore.OPERATORS` keeps the lab's spellings of the two array
operators, `array-contains` and `array-contains-any`, which google-cloud-firestore refuses with
its own `ValueError` (it spells them with underscores); nothing in either package filters with
them. The write probe commits its batch outside `errors.guard`, as in the lab, so a failure
there leaves `firestore_probes` as the client library's own exception, unsanitised. The runtime
and the command lines, with the quota gate that fails closed, are `cli.google_runtime` and
`cli.google` ([below](#the-google-cli-reads-the-provider-registry)).

The TiDB vector, identity, capability and quota modules are the lab's as well, with only their
imports changed. Their vector literals and statements and the float32 packing, the identity user
names, grants, settings-file keys, password length and alphabet and refusals, every statement,
parameter, outcome and report of the capability probes against a recording client, and the
quota queries and `Measurement`s are byte-for-byte the lab's:
[`tests/test_lab_compatibility_tidb.py`](tests/test_lab_compatibility_tidb.py) freezes them in the
same way, from the same commit. A generated password is never frozen, only its length and
character classes. The refusal for an existing user whose password is not stored still says
"rerun with --rotate <role>", an option of the lab's `tidb identities` command, kept unchanged for
the same reason as the messages above.

The CLI support, the configuration CLI and the TiDB CLI (`cli.support`, `cli.config` and
`cli.tidb`) are the lab's `publishing/cli_support.py`, `config/cli.py` and `tidb/cli.py`, with only
their imports and the default cache ([above](#the-cli-source-cache-has-a-neutral-default))
changed. They stay plain functions, `main(argv, environ=...)` and the command functions, and this
package installs no console script: the lab's `data-platform-lab config` and
`data-platform-lab tidb` keep calling them. Their module globals (`cli.tidb.time`,
`cli.tidb._source`, `cli.support.DEFAULT_CACHE` and the resolver `install_source_resolver` sets)
stay module globals with the same names, and the `prog` strings, every help text, message,
refusal and sanitised error, the exit codes, the JSON the commands print and write, and every
statement the TiDB CLI sends are the lab's bytes:
[`tests/test_lab_compatibility_cli_tidb.py`](tests/test_lab_compatibility_cli_tidb.py) freezes them
for representative commands, run against recording stand-ins for PyMySQL, from the same commit
and on Python 3.11 to 3.14; only argparse's own usage wrapping and choice quoting, which differ
between Python versions, are normalised. For the same reason the strings that name the lab are
kept: the `prog` strings `data-platform-lab config` and `data-platform-lab tidb`, the error when
no resolver is installed ("the data-platform-lab entry point installs one"), and the `--dataset`
example `gdp-resilience.wdi_observations`.

The MongoDB CLI (`cli.mongodb`) is the lab's `mongodb/cli.py`, with only its imports changed. It
stays a plain function, `main(argv, environ=..., driver=..., transport=...)`, that the lab's
`data-platform-lab mongodb` keeps calling, and its module globals `time` and `pinned_source` stay
module globals with the same names. The `prog` string, every help text, message, refusal and
sanitised error, the exit codes, the JSON the commands print and write, every call the CLI makes
through PyMongo and every request it sends to the Atlas Administration API are the lab's bytes:
[`tests/test_lab_compatibility_cli_mongodb.py`](tests/test_lab_compatibility_cli_mongodb.py)
freezes them in 81 cases, run against recording stand-ins for PyMongo and for the Administration
API's transport and `urlopen`, from the same commit and on Python 3.11 to 3.14, with the lab's
`DEFAULT_CACHE` and vector seed set; with this package's defaults only the cache passed to the
resolver and the probe vectors sent to the server change. The strings that name the lab are kept
for the same reason: the `prog` string `data-platform-lab mongodb` and the module docstring that
names it, and, from the modules the CLI calls, a local deployment's client `appname`
`data-platform-lab` and the access-list comment `data-platform-lab CI runner (temporary)`. Two lab behaviours are kept as
well: an abbreviated option of a command (`capabilities --wait 5`) is accepted, because only the
top-level parser refuses abbreviations, and `publish --apply --batch-size 0` lets the
publication's `ValueError` through instead of exiting with a JSON error.
The Google Cloud CLI and its runtime (`cli.google` and `cli.google_runtime`) are the lab's
`gcp/cli.py` and `gcp/runtime.py`, with only their imports changed; the lab's quota gate for
publications, `quota_gate`, moved with them and is `cli.google.quota_gate`. They stay plain
functions, `gcp_main`, `bigquery_main` and `firestore_main`, and the lab's
`data-platform-lab gcp`, `bigquery` and `firestore` keep calling them. Their module globals
(`cli.google.pinned_source`, which the lab's tests patch, and the default `Hooks`, which load the
real libraries) stay module globals with the same names, and the `prog` strings, every help
text, message, refusal and sanitised error, the exit codes and the JSON the commands print and
write are the lab's bytes, and so is what the commands do and in which order: the credentials,
REST requests and clients they open, every query, load, read and write, and every session
closed. Billing still fails closed: with billing enabled while `GCP_ALLOW_BILLING` is false,
every command that loads credentials stops before it touches a service; writes are refused
while the billing state is unknown; and standard BigQuery mode needs `GCP_ALLOW_BILLING=true`.
[`tests/test_lab_compatibility_cli_google.py`](tests/test_lab_compatibility_cli_google.py)
freezes all of it in 214 cases, run against recording stand-ins for google-auth and its REST
session, google-cloud-bigquery, google-cloud-firestore and pyarrow, from the same commit and on
Python 3.11 to 3.14, with the same normalisation. For the same reason the strings that name the
lab are kept: the `prog` strings `data-platform-lab gcp`, `data-platform-lab bigquery` and
`data-platform-lab firestore`, and the module docstring of `cli.google`.

### TiDB capability reports need a registered provider

`CapabilityReport.describe()` reads the documented evidence of `tidb-starter` through
`providers.registry.provider`, as the lab's report read the lab's registry; the probes,
`discover` and `CapabilityReport.observed` need no registry. In the lab `tidb-starter` is always
registered. Here, with no provider registered under that ID, `describe()` raises the registry's
`KeyError`, the lab's lookup error, which lists the registered IDs (none here):

```text
KeyError: "Unknown provider 'tidb-starter'; known: ."
```

A deployment registers its own `tidb-starter` provider before asking for a report, or
`providers.documented.TIDB_STARTER`, whose evidence is all `documented`.

### MongoDB capability reports need a registered provider

`CapabilityReport.describe()` compares each probe's outcome with the documented evidence of the
provider the report names, read from the provider registry
([above](#provider-registry)). The probes, `discover`, `CapabilityReport.outcome`, `cleanup`,
`search_index_total` and `quota.measure` need no registry, but until a deployment registers that
provider, `describe()` raises the registry's own error:

```text
KeyError: "Unknown provider 'mongodb-atlas'; known: ."
```

With the documented profile (`providers.documented.MONGODB_ATLAS`) registered as it is, every
capability reads `documented`; a deployment whose probes have run raises the evidence it has
verified in its own provider.

### MotherDuck capability reports need a registered provider

`CapabilityReport.describe()` sets each probe's outcome beside the documented evidence of
`motherduck`, read through `providers.registry.provider`, as the lab's report read the lab's
registry. The probes, `discover`, `CapabilityReport.outcome`, `quota.measure` and
`quota.activity` need no registry, but until a deployment registers `motherduck`,
`describe()` raises the registry's `KeyError`, the lab's lookup error:

```text
KeyError: "Unknown provider 'motherduck'; known: ."
```

A deployment registers its own `motherduck` provider before asking for a report, or
`providers.documented.MOTHERDUCK`, whose evidence is `documented` except for the document
store, which it documents as `unsupported`.

`cli.motherduck` reads the registry the same way: its `capabilities` describes the report through
it, and its `quota` and the quota gate of `publish --apply` assess the figures with the registry's
`assess`. With no `motherduck` registered, `capabilities` raises the `KeyError` above, and `quota`
and `publish --apply` raise the registry's `KeyError` for the measurements, as the lab's would:

```text
KeyError: "Unknown provider 'motherduck' in measurements."
```

### Google capability reports need registered providers

`CapabilityReport.describe()` sets each probe's outcome beside the documented evidence of
`bigquery` and `firestore`, the services its results name, read through
`providers.registry.provider`, as the lab's report read the lab's registry. The probes,
`CapabilityReport.outcome` and the quota measurements need no registry, but until a deployment
registers both providers, `describe()` raises the registry's `KeyError`, the lab's lookup error,
for the first one missing:

```text
KeyError: "Unknown provider 'bigquery'; known: ."
```

A deployment registers its own providers before asking for a report or assessing the quota
figures, or `providers.documented.BIGQUERY` and `providers.documented.FIRESTORE`, whose evidence
is `documented` except where they document a capability as `unsupported`.

### The configuration and TiDB CLIs read the provider registry

`cli.config`'s `providers` and `quota` commands, and the choices of its `quota --provider`, read
the provider registry ([above](#provider-registry)), as the lab's read the lab's registry, in
which every provider is registered. Here, until a deployment registers its providers, `providers`
lists none, `quota` assesses nothing and `quota --provider` accepts no value. `cli.tidb`'s
`capabilities` describes its report through the registry
([above](#tidb-capability-reports-need-a-registered-provider)), and its `quota` and the quota gate
of `publish --apply` assess the figures with the registry's `assess`: with no `tidb-starter`
registered, they raise the registry's `KeyError`, as the lab's would:

```text
KeyError: "Unknown provider 'tidb-starter' in measurements."
```

### The MongoDB CLI reads the provider registry

`cli.mongodb`'s `capabilities` describes its report through the registry
([above](#mongodb-capability-reports-need-a-registered-provider)), and its `quota` and the quota
gate of `publish --apply` assess the figures with the registry's `assess`, as the lab's read the
lab's registry. With no `mongodb-atlas` registered, each raises the registry's `KeyError`, as the
lab's would: `capabilities` the lookup error shown above, and `quota` and the gate

```text
KeyError: "Unknown provider 'mongodb-atlas' in measurements."
```

A local deployment reports as the provider `mongodb`. Its `quota` prints the lab's "local
deployment" note and assesses nothing, but its `publish --apply` still runs the quota gate, which
raises `KeyError` unless a registered `mongodb` provider declares the quotas the figures name.
The lab's own local provider declares none, so there the command raises
`KeyError: "mongodb has no quota named 'storage'."`, and so it does here.
### The Google CLI reads the provider registry

`cli.google`'s `gcp capabilities` describes its report through the registry
([above](#google-capability-reports-need-registered-providers)), and `gcp quota` and the quota
gate of `bigquery publish --apply` and `firestore publish --apply` (`quota_gate`) assess the
figures with the registry's `assess`, as the lab's read the lab's registry, in which `bigquery`
and `firestore` are always registered. Until a deployment registers both, they raise the
registry's `KeyError`, which `cli.google_runtime.run` lets through after closing every session,
as the lab's would:

```text
KeyError: "Unknown provider 'bigquery' in measurements."
```

The other commands need no registry. With `providers.documented.BIGQUERY` and
`providers.documented.FIRESTORE` registered, the gate decides over their documented quotas and
still refuses a publication while a figure it needs is unmeasured.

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
Kafka broker against a recording stand-in for confluent-kafka, the run-metadata store against
a fake connection, and the MySQL client and publication against fake connections and an
in-memory database. With the extras installed, the real drivers are checked offline:
confluent-kafka's factories, psycopg's binary build rejecting a malformed DSN before it
connects, PyMySQL building a deferred (unconnected) connection from every argument the
connector passes, and pyarrow writing the Parquet files the row reader reads. CI runs the checks
on Python 3.11 to 3.14 on Linux and on Windows at both ends of that range, builds the wheel and
sdist, and imports every module from the wheel in a clean environment, once without extras and
once with each of `s3`, `kafka`, `postgresql`, `parquet`, `mysql`, `mongodb`, `duckdb`,
`motherduck`, `bigquery`, `firestore`, `gcp`, `gcs` and `pubsub`.

The MongoDB store, the capability probes and the quota figures are tested against an
in-memory stand-in for PyMongo, and the Atlas client against a recording transport. With the
`mongodb` extra installed, PyMongo is checked offline as well: it accepts the store's client
arguments without connecting, and the store's error categories cover its own error classes.

The analytical engine is tested against in-memory DuckDB databases and recording stand-ins for
a DuckDB connection, and publication against an in-process stand-in for MotherDuck: one DuckDB
database shared by a writing and a verifying session, each attached to `example_db`. The
capability probes and quota figures run against the same kind of stand-in, which also refuses
what SaaS mode refuses, answers `EXPLAIN` with MotherDuck's operator markers and holds the
usage tables of `md_information_schema`, with `motherduck` registered through
`install_providers` for the reports and quota assessments. In CI,
the wheel with the `duckdb` or `motherduck` extra opens a local session and checks that its
configuration is locked, with `motherduck` it registers a publication's Arrow table in that
session, and without DuckDB it checks that the engine names the missing driver.

The Google modules are tested against the lab's stand-ins for google-auth, the Google REST APIs,
google-cloud-bigquery and google-cloud-firestore, and against recording Cloud Storage and Pub/Sub
clients; no test calls a Google API. With the extras installed, the real client libraries are
checked offline with anonymous credentials. In CI, the wheel with each Google extra builds that
extra's clients offline and refuses the others, naming their extras; with `bigquery` and `gcp`,
pyarrow is installed too. The capability reports and quota assessments run with `bigquery` and
`firestore` registered through `install_providers`.

The TiDB modules are tested the same way: identity provisioning against a fake administrator and
a temporary settings file, the probes and quota figures against recording stand-ins, and
capability reports and quota assessments with `tidb-starter` registered through
`install_providers`, as a deployment registers it. The byte-equality tests record a generated
password only as its length and character classes.

## Licence

[PolyForm Noncommercial License 1.0.0](LICENSE), since 2026-12-10. Any noncommercial use is
permitted, including personal research and use by educational, public research and government
institutions. Commercial use needs a separate licence from the copyright holder
([DiogoRibeiro7](https://github.com/DiogoRibeiro7)).

Releases up to and including `v0.2.0` were published under the MIT License, carried over from
`data-platform-lab`, and remain available under it.
