# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

## [0.2.1] - 2026-12-10

### Changed

- Licence: the PolyForm Noncommercial License 1.0.0 replaces the MIT License (see
  [LICENSE](LICENSE)). The code is that of 0.2.0, which remains available under the MIT License.
- Pin `data-platform-core` v0.2.1 (`11ea047d36dc5c1bc38b3950cd68f2c1568b94e3`): core's 0.2.0 code
  under the same licence.

## [0.2.0] - 2026-12-07

The provider registry and the documented provider profiles, the lab's Parquet row reader and
MySQL-protocol client and publication, its document publication, MongoDB document store,
Atlas Administration API client, MongoDB capability probes and quota figures, its analytical
engine and MotherDuck account and publication, and its Google Cloud clients (errors,
credentials, project and billing state, BigQuery, Cloud Storage and Pub/Sub), extracted from
`data-platform-lab` at the same source commit as 0.1.0, `d8ad4d5`
(see [PROVENANCE.md](PROVENANCE.md)). They use
`data_platform_core.config.extensions`, core's table contract (`data_platform_core.tables`) and
its document contract (`data_platform_core.documents.contracts`), all new in core 0.2.0, which
this package already requires, and the MotherDuck account uses core's `Rejected`
(`data_platform_core.errors`).
Core's `tables`, `errors` and `documents.contracts` are identical to the lab's modules at that
commit, so every publication's `PublicationError` is core's.
The Cloud Storage and Pub/Sub adapters implement core's `BlobStore` and `EventBroker`.
The TiDB vector, identity, capability and quota modules come from the same source commit too,
with only their imports changed; they need no new extra.
The MotherDuck capability probes and quota figures come from the same source commit as well,
with only their imports changed and the seed of their probe vectors made a module global
(below); they need no new extra.
The Google Cloud Firestore adapter, BigQuery publication, capability probes and quota figures
come from the same source commit too, with only their imports changed, and bring the
`firestore` and `gcp` extras.
The lab's CLI support, configuration CLI and TiDB CLI come from the same source commit as plain
functions, with only their imports and the default source cache changed; they need no new extra
and install no console script.
The lab's MongoDB CLI comes from the same source commit as a plain function too, with only its
imports changed; it needs no new extra.
The lab's MotherDuck CLI comes from the same source commit as plain functions too, with only its
imports and the default of `query --cache-root` changed; it needs no new extra.
The lab's Google Cloud CLI and its runtime come from the same source commit as plain functions
too, with only their imports changed, and bring the lab's quota gate for publications with them;
they need no new extra and install no console script.

### Added

- Provider registry (`data_platform_connectors.providers.registry`): `install_providers`, with
  which a deployment registers its own providers; the `REGISTRATIONS` extension point, whose
  loaders run before every lookup; `PROVIDERS`, a live read-only view of the registry;
  `registry()`, a read-only snapshot; and the lab's `provider`, `providers_for` and `assess`,
  unchanged. A conflicting or mis-keyed registration raises `RegistryError` and registers
  nothing; an equal one is a no-op.
- Documented provider profiles (`data_platform_connectors.providers.documented`): `PROFILES`,
  the public vendor facts of Cloudflare R2, Neon, TiDB Cloud Starter, MongoDB Atlas M0,
  MotherDuck Lite, the BigQuery Sandbox and Firestore's free quota (services, plans, documented
  capabilities, free-tier quotas and their sources), with every deployment field empty and the
  status `inactive`; and `drift`, which lists where a deployment's provider departs from its
  profile.
- Byte-equality tests frozen from the lab: the provider report, capability listings, lookups and
  quota assessments and errors for the same registered providers, and the public facts and
  assessments of the lab's own registry, reproduced by the documented profiles.
- `parquet`: `read_parquet_rows`, every row of one Parquet file in a table contract's column
  order, behind the new `parquet` extra (`pyarrow >=17.0.0`, the constraint the lab gets
  through pyiceberg's `pyarrow` extra).
- Relational (`data_platform_connectors.relational`):
  - `mysql.client`: `MySQLClient`, a pooled client for MySQL-protocol databases with explicit
    transactions, value-free `MySQLError`s, identifier quoting and a read-only statement
    check; its `pymysql_connector` needs the new `mysql` extra (`pymysql >=1.1,<2.0`);
  - `mysql.types`: logical column types as MySQL/TiDB column types, and server types reduced to
    families; needs no extra;
  - `mysql.publication`: idempotent, content-addressed publication of one verified table
    (`<name>__<sha256[:12]>`, then `_r2` to `_r9`) with the `dpl_publications` ledger,
    `MySQLSink` and `MySQLVerifier`; it re-exports `read_parquet_rows` and loads no driver
    itself.
- Byte-equality tests frozen from the lab: the MySQL column types and families, the identifier,
  value and statement helpers, the arguments `pymysql.connect` receives, every call, statement,
  parameter and sanitised error of the client against a recording stand-in for PyMySQL, the
  publication's table and ledger names, DDL, inserts, content hashes, plans, receipts and
  refusals against an in-memory database, and the rows `read_parquet_rows` returns from small
  Parquet files written by pyarrow.
- Document publication (`data_platform_connectors.document.publication`): `DocumentPlan`,
  `publish`, `verify`, `DocumentReceipt`, the `DocumentSink` protocol, `LEDGER` and
  `Document`.
- MongoDB (`data_platform_connectors.document.mongodb`):
  - `store`: `MongoDocumentStore`, the PyMongo document sink, behind the new `mongodb`
    extra (`pymongo >=4.10,<5.0`, the lab's constraint), with `MongoStoreError`, `sanitise`,
    `guard` and `load_driver`;
  - `atlas`: `AtlasApi`, the Atlas Administration API client over `urllib` (no extra), with
    `AtlasApiError`, `ClusterTier`, `parse_cluster`, `runner_address`, `require_free_tier`
    and `TierRejected`;
  - `capabilities`: capability discovery through a `MongoDocumentStore` (no driver import of its
    own): the CRUD, validation, aggregation, transaction, change-stream, text-index,
    vector-storage and exact-similarity probes and, with `search=True`, the Atlas Search and
    Atlas Vector Search probes; `discover`, `cleanup`, `CapabilityReport`, `ProbeResult`,
    `ProbeMismatch`, `ProbeSkipped`, `similarity_pipeline`, `search_index_total` and the
    `VECTOR_SEED` module global;
  - `quota`: `measure`, the free-tier consumption a database login can observe as core
    `Measurement`s, each with its basis (`estimated`, `measured` or `lower-bound`), and no value
    where the Free tier does not expose a figure to a database login.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_documents.py`](tests/test_lab_compatibility_documents.py)):
  collection names, document identifiers, content hashes and ledger entries, every call the
  store makes on PyMongo and every request the Atlas client sends, with every outcome and
  error message.
- Byte-equality tests frozen from the lab for the capability probes and quota figures
  ([`tests/test_lab_compatibility_mongodb.py`](tests/test_lab_compatibility_mongodb.py)): every
  command the probes send through the store, the search-index definitions and queries, the
  cleanup, the capability reports, the quota `Measurement`s and `search_index_total`, for
  results that pass, fail or are skipped, with the lab's vector seed set; and the vector
  scenarios again with the default seed. The lab's capability and quota tests that need no
  cluster moved here too.
- The dependency boundary test covers `providers` and `document.publication` (the standard
  library and core only) and allows `pyarrow` only in `parquet`, `pymysql` only in
  `relational.mysql.client` and `pymongo` only in `document.mongodb.store`;
  `relational.mysql.types`, `relational.mysql.publication`, `document.mongodb.atlas`,
  `document.mongodb.capabilities` and `document.mongodb.quota` import no driver. CI imports
  every module from the wheel with each of the `parquet`, `mysql` and `mongodb` extras too.
- Analytical (`data_platform_connectors.analytical`):
  - `engine`: `AnalyticalEngine` over local DuckDB and MotherDuck with explicit `local`, `remote`
    and `hybrid` policies and no fallback; the local policy refuses MotherDuck references, turns
    extension auto-loading off and locks its configuration; read-only sessions accept one
    `SELECT`; errors are sanitised; execution plans are read from MotherDuck's markers;
  - `motherduck.account`: the account behind a token, its organisation match, and the gate that
    refuses another account's token and hosted writes on any plan but Lite;
  - `motherduck.publication`: reconciled publication of one pinned table to a content-addressed
    table, accepted in the `dpl_publications` ledger;
  - `motherduck.capabilities`: `discover`, which runs the capability probes (server catalogue,
    the local policy's guard and SaaS-mode isolation, a JSON column, rollback and commit, a
    grouped aggregate, a local-to-remote join, vector storage and cosine similarity) through
    one remote and one hybrid engine and then drops the `dpl_probe_*` tables; `Probes`,
    `ProbeResult`, and `CapabilityReport`, whose `describe()` looks `motherduck` up in the
    provider registry; `VECTOR_SEED`, the seed of the probe vectors. The join probe needs the
    `motherduck` extra;
  - `motherduck.quota`: `measure`, the storage (a lower bound) and compute (estimated) figures
    SQL exposes as core `Measurement`s, with users and service accounts unknown, and
    `activity`, this month's query count, execution time and transfer (observed, not
    metered).
- The extras `duckdb` (`duckdb >=2.0.1,<3.0`, the lab's constraint) and `motherduck` (`duckdb`
  and `pyarrow`, under the `parquet` extra's constraint).
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_analytical.py`](tests/test_lab_compatibility_analytical.py)): the
  engine's DuckDB connections and their configuration, the local policy's decisions, read-only
  decisions from DuckDB's parser, every statement the engine and a publication send with its
  parameters, the table names and ledger DDL, Arrow types, receipts and account reports.
- The dependency boundary test allows `duckdb` only in `analytical.engine`, and `pyarrow` in
  `analytical.motherduck.publication` as well as `parquet`. CI imports every module from the
  wheel with each of the `duckdb` and `motherduck` extras too.
- Byte-equality tests frozen from the lab for the MotherDuck capability probes and quota
  figures
  ([`tests/test_lab_compatibility_motherduck.py`](tests/test_lab_compatibility_motherduck.py)),
  in 70 cases with the lab's seed and 2 with the default: every statement and parameter of each
  probe, of `discover` and of the cleanup, against a recording engine with scripted refusals,
  failures and mismatches, every probe result and outcome, the reports with the registry
  holding the documented profile, a deployment's verified provider, nothing, or another
  provider only, the probe vectors, and the quota queries, `Measurement`s and activity.
- New tests for the MotherDuck capability probes and quota figures against an in-memory
  DuckDB playing MotherDuck (`tests/test_analytical_motherduck_capabilities.py` and
  `tests/test_analytical_motherduck_quota.py`): the lab tests these modules only through its
  `motherduck` command, whose tests come here with `cli.motherduck` (below). They cover every
  probe verified and the tables dropped, failed probes, the seed, reports with the documented
  profile, a deployment's provider or nothing registered, and quota figures assessed against
  the documented quotas.
- The dependency boundary test allows `pyarrow` in `analytical.motherduck.capabilities` too,
  and covers `analytical.motherduck.quota`, which imports no driver; the package test checks
  that both use core's provider model, the registry's `provider` and the MotherDuck
  settings' `PROVIDER_ID`, and that only the join probe needs pyarrow.
- The MotherDuck CLI (`data_platform_connectors.cli.motherduck`), the lab's module with only its
  imports and the default of `query --cache-root` changed: `check`, `connect`, `capabilities`,
  `inspect`, `quota`, `publish`, `reconcile`, `compare` and `query`, a plain
  `main(argv, environ=..., engines=...)` with `default_engines`, `export_parquet` and
  `install_parquet_exporter`, through which a deployment installs the verified Parquet exporter
  that `query --parquet-out` writes with. It imports no driver: `check` and a `publish` preview
  need no extra, and `motherduck` covers every other command.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_cli_motherduck.py`](tests/test_lab_compatibility_cli_motherduck.py)),
  in 90 cases, on Python 3.11 to 3.14: the `prog` string, help texts, messages, warnings,
  refusals and sanitised errors, the exit codes, the JSON the commands print and write, and
  every statement the commands send through the engine to one in-memory DuckDB database behind
  recording stand-ins, with argparse's version-specific usage wrapping and choice quoting
  normalised and the probe vectors drawn from a neutral seed.
- Tests moved from the lab: the MotherDuck command's tests (`tests/test_cli_motherduck.py`), with
  neutral fixtures, the documented `motherduck` profile registered and a stand-in for the
  Parquet exporter. New: the default cache read when the parser is built, `query --parquet-out`
  without an exporter, and `quota` with no provider registered.
- The dependency boundary test covers `cli.motherduck`, which imports the standard library, core
  and this package only, and refuses DuckDB and pyarrow in it; the package test checks that it
  uses core's `Action`, `gate`, `Rejected` and `PublicationError`, the registry's `assess`, the
  shared support, the engine and the MotherDuck modules. CI runs the MotherDuck CLI's `check` from
  the wheel with every extra, a local `query` with the `motherduck` extra, and the same `query`,
  which exits 3 naming DuckDB, without the `duckdb` and `motherduck` extras.
- Google Cloud (`data_platform_connectors.google`):
  - `errors`: `GcpError`, `GcpPolicyError` and the sanitisation of Google failures; needs no
    extra;
  - `auth`: Application Default Credentials, refusing service account key files;
  - `project`: project identity, billing state and `enforce_billing`, which keeps billing
    disabled;
  - `bigquery`: `BigQueryAdapter`, with Sandbox refusals, dry runs and byte ceilings;
  - `storage`: `GcsBlobStore`, core's `BlobStore` on Cloud Storage, inactive until a bucket is
    configured;
  - `pubsub`: `PubSubEventBroker`, core's `EventBroker` on Pub/Sub, inactive until a topic is
    configured.
- The extras `bigquery` (`google-auth >=2.40,<3.0`, `google-cloud-bigquery >=3.30,<4.0` and
  `pyarrow`), `gcs` (`google-auth`, `google-cloud-storage >=2.19,<4.0`) and `pubsub`
  (`google-auth`, `google-cloud-pubsub >=2.28,<3.0`), with the lab's constraints. Unlike the
  lab's, `bigquery` also installs pyarrow, under the `parquet` extra's constraint, because
  `BigQueryAdapter.arrow` needs it: a deliberate packaging difference, since the lab always has
  pyarrow through pyiceberg.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_google.py`](tests/test_lab_compatibility_google.py)): the
  sanitised errors, credential classification, the REST requests and the billing decision when
  billing is enabled, disabled or unknown, BigQuery job configurations, labels, reports and
  results, Cloud Storage object names and metadata, and Pub/Sub keys, attributes and message
  bytes; with google-cloud-bigquery installed, the JSON its job configurations send. The lab's
  Google tests and stand-ins come too, with offline checks of the real client libraries.
- The dependency boundary test allows `google` only in `google.auth`, `google.bigquery`,
  `google.storage` and `google.pubsub`, and in each only its own client library, by full name;
  `google.errors` imports the standard library only. CI imports every module from the wheel
  with each of the `bigquery`, `gcs` and `pubsub` extras too.
- TiDB (`data_platform_connectors.relational.tidb`), the lab's modules with only their imports
  changed:
  - `vector`: `VECTOR` literals and their parsing, float32 rounding, the column type, and the
    distance, k-nearest-neighbour and vector-index SQL; it re-exports the provider-neutral
    helpers of `data_platform_connectors.vector`;
  - `identities`: `provision`, which creates the writer and reader identities
    (`<prefix>.dpl_writer`, `<prefix>.dpl_reader`) with locally generated passwords and grants
    on one database, `generate_password` and `granted_privileges`;
  - `capabilities`: the reader and writer capability probes on permanent `dpl_probe_*` tables,
    `discover`, and `CapabilityReport`, whose `describe()` looks `tidb-starter` up in the provider
    registry;
  - `quota`: `measure`, the storage and connection figures SQL can see as core `Measurement`s,
    with request units unknown.
  None needs an extra of its own: they work through a `MySQLClient`, whose connector needs
  `mysql`.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_tidb.py`](tests/test_lab_compatibility_tidb.py)), in 112
  cases: the vector literals, parsing, float32 packing and SQL; the identity user names, grants,
  settings-file keys, password length and alphabet (never a password) and refusals against a
  fake administrator; every statement, parameter, outcome and report of the capability probes
  against a recording client, with the registry holding the documented profile, a deployment's
  verified provider, nothing, or another provider only; and the quota queries and `Measurement`s.
- Tests moved from the lab: the TiDB vector tests, and the identity, probe and report tests that
  need no cluster. New: a report without a registered provider, a report from the documented
  profile, and quota figures assessed against the documented quotas.
- The dependency boundary test covers the four TiDB modules, which import the standard library,
  core and this package only, and the package test checks that they use core's provider model and
  dotenv, the registry's `provider` and the MySQL client.
- Google Cloud, continued (`data_platform_connectors.google`), the lab's modules with only their
  imports changed:
  - `firestore`: `FirestoreAdapter`, a `DocumentSink` on one Firestore Native database, with
    `document_id`, Firestore's size rules (`value_size`, `document_size`,
    `estimated_storage`), `Page`, `PartialWriteError`, `DocumentRejectedError` and
    `default_client`, which needs the new `firestore` extra;
  - `publication`: `TablePlan`, `publish`, `verify`, `accepted`, `reverify`, `ledger_entries`,
    `Receipt` and `ExpiredPublicationError`: one pinned table loaded into BigQuery, verified
    through a separate client and accepted once in Firestore's `dpl_bigquery_publications`;
  - `capabilities`: `bigquery_probes`, `firestore_probes`, `ProbeResult`, `ProbeMismatchError`
    and `CapabilityReport`, whose `describe()` looks `bigquery` and `firestore` up in the
    provider registry;
  - `quota`: `bigquery_measurements`, `firestore_measurements`, `estimated_platform_storage`,
    `projected`, `month_start` and `pacific_midnight`, as core `Measurement`s.
- The extras `firestore` (`google-auth`, `google-cloud-firestore >=2.20,<3.0`, the lab's
  constraint) and `gcp` (`google-auth`, `google-cloud-bigquery`, `google-cloud-firestore` and
  `pyarrow`), the lab's extra for its two active services; like `bigquery`, and unlike the lab's,
  `gcp` installs pyarrow, which the publication's Parquet needs.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_google_publication.py`](tests/test_lab_compatibility_google_publication.py)),
  in 159 cases, against recording stand-ins for google-cloud-firestore, google-cloud-bigquery,
  pyarrow and the REST transport: document IDs and sizes, every Firestore request and failure,
  the database checks, the BigQuery load job, verification queries, labels and JSON
  description, publication plans, receipts and refusals for each failing gate, the capability
  probes and reports with the registry holding the documented profiles, a deployment's verified
  providers, one of them or nothing, the quota `Measurement`s from metadata and Cloud
  Monitoring (paged, refused for billing, estimated, without time-zone data), and `assess` and
  `gate` over them with the documented profiles registered.
- Tests moved from the lab: its Firestore and BigQuery publication tests
  (`tests/test_google_firestore.py`, `tests/test_google_publication.py`), the capability and
  quota tests of its `gcp` command that need no project (`tests/test_google_capabilities.py`),
  and its Firestore stand-ins (`tests/gcp_fakes.py`). New: reports without registered providers
  and with the documented profiles, the documented quotas gating the figures, and the
  `firestore` extra checked offline with anonymous credentials.
- The dependency boundary test allows `google.cloud.firestore` only in `google.firestore` and
  `pyarrow` in `google.publication`; `google.capabilities` and `google.quota` import no client
  library. CI imports every module from the wheel with each of the `firestore` and `gcp`
  extras too.
- Command-line functions (`data_platform_connectors.cli`), the lab's modules with only their
  imports and the default cache changed:
  - `support`: the provider CLIs' exit codes, `emit`, `add_pin_arguments`, `is_large`,
    `install_source_resolver` and `pinned_source`, and the `DEFAULT_CACHE` module global;
  - `config`: the configuration CLI (`files`, `check`, `roles`, `providers`, `quota`);
  - `tidb`: the TiDB CLI (`check`, `connect`, `identities`, `capabilities`, `publish`, `verify`,
    `tiflash`, `quota`).
  Each CLI is a plain `main(argv, environ=...)`; no console script is installed. None needs an
  extra; `tidb` connects through `relational.mysql.client`, whose connector needs `mysql`.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_cli_tidb.py`](tests/test_lab_compatibility_cli_tidb.py)), in 95
  cases, on Python 3.11 to 3.14: the `prog` strings, help texts, messages, refusals and sanitised
  errors, the exit codes, the JSON the commands print and write, and every statement the TiDB CLI
  sends through a recording stand-in for PyMySQL, with argparse's version-specific usage wrapping
  and choice quoting normalised.
- Tests moved from the lab: the TiDB CLI's settings, refusal and exact-pin tests, the
  configuration CLI's check and catalogue tests, and the CLI support's resolver tests. New: the
  neutral default cache, read when the pin arguments are added, and the configuration catalogues
  with no provider registered.
- The dependency boundary test covers the `cli` modules, which import the standard library, core
  and this package only (`cli.support` the standard library and core only); the package test
  checks that they use core's provider model and `Rejected`, the registry's lookups, the shared
  support and the MySQL client. CI runs the TiDB CLI's `check` from the wheel with every extra,
  and `connect`, which exits 3 naming PyMySQL, without the `mysql` extra.
- `cli.mongodb`: the MongoDB CLI (`check`, `connect`, `tier`, `access`, `capabilities`,
  `inspect`, `quota`, `publish`, `reconcile`), the lab's module with only its imports changed, a
  plain `main(argv, environ=..., driver=..., transport=...)` with no console script. It needs no
  extra; the commands that open a database do so through `document.mongodb.store`, whose driver
  needs `mongodb`.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_cli_mongodb.py`](tests/test_lab_compatibility_cli_mongodb.py)),
  in 81 cases, on Python 3.11 to 3.14: the `prog` string, help texts, messages, refusals and
  sanitised errors, the exit codes, the JSON the commands print and write, every call the CLI
  makes through a recording stand-in for PyMongo over an in-memory server and every request it
  sends through a recording Atlas transport or `urlopen`, with the lab's `DEFAULT_CACHE` and
  vector seed set, and argparse's version-specific usage wrapping and choice quoting normalised.
  With this package's defaults the same cases give the same output, and only the cache passed to
  the resolver and the probe vectors change.
- Tests moved from the lab: the MongoDB CLI's tests that need no cluster
  (`tests/test_cli_mongodb.py`), with neutral fixtures. New: the pins resolved by the installed
  resolver with the default cache, and `quota` and `publish --apply` with no provider registered.
- The dependency boundary test covers `cli.mongodb`, which imports the standard library, core and
  this package only and reaches PyMongo through `document.mongodb.store`; the package test checks
  that it uses core's provider model, `Rejected` and `PublicationError`, the registry's `assess`,
  the shared support, and this package's MongoDB store, Atlas client, settings, capability and
  quota modules and document publication. CI runs the MongoDB CLI's `check` from the wheel with
  every extra, and `connect`, which exits 3 naming PyMongo, without the `mongodb` extra.
- The Google Cloud CLI and its runtime, the lab's modules with only their imports changed:
  - `cli.google`: `gcp_main` (`check`, `auth`, `health`, `capabilities`, `quota`),
    `bigquery_main` (`inspect`, `query-plan`, `query`, `publish`, `verify`, `publications`) and
    `firestore_main` (`inspect`, `query`, `publish`, `verify`), each
    `(argv, environ=..., hooks=...)`, and `quota_gate`, the publications' quota gate, which
    fails closed on an unmeasured figure;
  - `cli.google_runtime`: `Hooks`, `Session`, `fail` and `run`: credentials under the lab's
    policy, the billing state read and enforced before any adapter opens, sanitised failures
    with the exit codes 2, 3 and 4, and every session closed.
  No console script is installed. Neither module imports a Google library or pyarrow: `gcp
  check` and publication plans need no extra, and the `gcp` extra covers every command.
- Byte-equality tests frozen from the lab
  ([`tests/test_lab_compatibility_cli_google.py`](tests/test_lab_compatibility_cli_google.py)),
  in 214 cases, on Python 3.11 to 3.14: the `prog` strings, help texts, messages, refusals and
  sanitised errors, the exit codes, the JSON the commands print and write, and every credential
  load, REST request, query, load, read and write, and session close, in order, against
  recording stand-ins for google-auth and its REST session, google-cloud-bigquery,
  google-cloud-firestore and pyarrow; and `quota_gate` and `run` on their own.
- Tests moved from the lab: the `gcp`, `bigquery` and `firestore` command tests
  (`tests/test_cli_google.py`), with the documented BigQuery and Firestore profiles registered,
  and the quota gate's own test, which `tests/test_google_publication.py` could not take while
  the gate stayed in the lab.
- The dependency boundary test covers `cli.google` and `cli.google_runtime`, which import the
  standard library, core and this package only; the package test checks that they use core's
  `Action`, `Measurement`, `gate`, `Rejected`, `ConfigurationError` and `PublicationError`, the
  registry's `assess`, the shared support and the `google` modules. CI runs `gcp check` from the
  wheel with every extra, and `gcp auth`, which exits 3 naming google-auth, without a Google
  extra.

### Fixed

- `relational.mysql.client.is_read_only_statement` reads the rest of an `EXPLAIN`, `DESCRIBE` or
  `DESC` statement when its words are separated by tabs or newlines, not only spaces. Before, such
  a statement was checked as if nothing followed the first word, so `EXPLAIN	DELETE	FROM	t`
  and its `ANALYZE` form were accepted as reads. The same fix is in data-platform-lab.

### Differs from data-platform-lab

- **The MongoDB probe vectors have a neutral seed.**
  `document.mongodb.capabilities.VECTOR_SEED` is `"dpl-probe"` (the lab seeded the probe
  vectors with the name of its own Atlas cluster). It is a module global read on every call, so
  the lab sets its own value at start-up and keeps its probe vectors, and every call and report,
  byte for byte. Under another seed no frozen probe passes, fails or is skipped differently; the
  overlap with exact search that the Vector Search probe reports can differ.
- **The MotherDuck probe vectors have a neutral seed.**
  `analytical.motherduck.capabilities.VECTOR_SEED` is `"dpl-probe"` (the lab hard-coded
  `"dpl-motherduck"`, which names its deployment). It is a module global read on every run, so
  the lab sets `VECTOR_SEED = "dpl-motherduck"` at its root, as it sets the TiDB
  `DEFAULT_DATABASE`, and keeps its probe vectors, and every statement and report, byte for
  byte. Another seed changes only the vectors the probes insert and the query vector they rank
  by; in the frozen vector scenarios every probe passes or fails as with the lab's seed.
- **The MotherDuck CLI reads the default source cache when it builds its parser.** The default
  of `cli.motherduck`'s `query --cache-root` is `cli.support.DEFAULT_CACHE` (below) as it stands
  each time `main` builds the parser; the lab's `motherduck/cli.py` imported the value once, so a
  value set afterwards never reached it. With the lab's value set at start-up, every default and
  every call to its resolver is the lab's, byte for byte.
- **The CLI source cache has a neutral default.** `cli.support.DEFAULT_CACHE`, the default
  `--cache-root` of `add_pin_arguments`, is `~/.cache/data-platform-connectors/sources` (the lab's
  was its research cache, `~/.cache/data-platform-lab/research`). It is a module global read every
  time the pin arguments are added, so the lab sets its own value at start-up and keeps every
  default and every call to its resolver byte for byte.

### Kept from data-platform-lab

- Without pyarrow, `read_parquet_rows` lets the `ModuleNotFoundError` through, and without
  PyMySQL the connector raises the client's `MySQLError`, "connect failed: PyMySQL is not
  installed (poetry install --extras tidb).", naming the lab's extra (here it is `mysql`). Both
  are the lab's behaviour, unchanged.
- The PyMySQL `program_name` connection attribute is `data-platform-lab`, as the lab's tests and
  the session metadata TiDB has recorded expect, and the publication still asks an administrator
  to remove orphaned tables "(tidb cleanup)".
- The client takes its database from `TidbSettings`; with this package's TiDB settings there is
  no default database (see 0.1.0), so `TIDB_DATABASE` must be set unless the caller sets
  `relational.tidb.settings.DEFAULT_DATABASE`.
- Without PyMongo, `MongoDocumentStore` raises its own sanitised `MongoStoreError`
  ("connect failed: PyMongo is not installed (poetry install --extras mongodb)."), not a
  `DependencyError`.
- The Atlas access-list comment `data-platform-lab CI runner (temporary)`
  (`document.mongodb.atlas.COMMENT`).
- The probes' collection and index names (`dpl_probe_*`, with `dpl_probe_search` and
  `dpl_probe_vector`), the Free-tier limit of three search indexes, the waits and every probe
  message. `cleanup` drops every probe collection, and with it any search index a probe made.
- `CapabilityReport.describe()` reads the provider it names from the registry, which starts
  empty: until a deployment registers that provider (for example `mongodb-atlas`), it raises the
  registry's `KeyError` ("Unknown provider 'mongodb-atlas'; known: ."). The probes, `discover`
  and `quota.measure` need no registry.
- A probe whose input is missing (the probe vectors for exact similarity and Atlas Vector Search,
  the probe texts for Atlas Search) is reported `failed` with the detail
  "unexpected ProbeSkipped", not `skipped`: it raises `ProbeSkipped` inside the store's `guard`,
  which turns any exception other than a `MongoStoreError` into a sanitised one.
- Without DuckDB, the engine raises its own `AnalyticalError` ("DuckDB is not installed (poetry
  install --extras motherduck, or analytics)"), not a `DependencyError`; without pyarrow,
  building a publication's Arrow table raises `ModuleNotFoundError`. Both are the lab's, unchanged.
- `CapabilityReport.describe()` looks `motherduck` up in the provider registry, as the lab's did.
  The lab always had it registered; here, with nothing registered under that ID, it raises the
  registry's `KeyError`, "Unknown provider 'motherduck'; known: .", the lab's lookup error. The
  probes, `discover`, `outcome` and the quota figures need no registry.
- The MotherDuck probe names and tables (`dpl_probe_*`, `__dpl_local_ids`), the local file name
  `dpl-saas-mode-probe.csv` and every message. Without pyarrow the join probe lets
  `ModuleNotFoundError` through, after `discover` has dropped the probe tables.
- The MotherDuck CLI's `prog` string, `data-platform-lab motherduck`, and every help text,
  message and warning, including "The token expires within 14 days; rotate it
  (docs/motherduck.md).", which points to the lab's documentation, and the error without an
  exporter, "No Parquet exporter is installed; the data-platform-lab entry point installs one."
  Its subcommands accept abbreviated options (`query --sq` for `--sql`), as the lab's did: only
  the top-level parser sets `allow_abbrev=False`.
- The MotherDuck CLI's `capabilities`, `quota` and the quota gate of `publish --apply` read the
  provider registry, as the lab's read the lab's. With no `motherduck` registered, `capabilities`
  raises the registry's `KeyError` ("Unknown provider 'motherduck'; known: .") and `quota` its
  `KeyError` for the measurements ("Unknown provider 'motherduck' in measurements.").
- The BigQuery job label `dpl` is `data-platform-lab`, as recorded on the lab's jobs.
- Without google-auth, the Google modules raise `GcpError`, "google-auth is not installed (poetry
  install --extras gcp)", naming the lab's `gcp` extra, which this package now has too;
  the refusals of the inactive Cloud Storage and Pub/Sub adapters point to the lab's
  `docs/google-cloud.md`.
- `CapabilityReport.describe()` looks `tidb-starter` up in the provider registry, as the lab's
  did. The lab always had it registered; here, with nothing registered under that ID, it raises
  the registry's `KeyError`, "Unknown provider 'tidb-starter'; known: .", the lab's lookup error.
- The probe tables (`dpl_probe_events`, `dpl_probe_documents`, `dpl_probe_vectors`,
  `dpl_probe_texts`) are permanent and reused, because the writer holds no `DROP` or `DELETE`;
  the reader's refused `dpl_probe_reader_denied` is never created.
- Every TiDB message is unchanged, including the identity refusal that advises "rerun with
  --rotate <role>", an option of the lab's `tidb identities` command.
- Every Firestore contract document records `"enforced_by": "data-platform-lab"`, every BigQuery
  table description names `"publisher": "data-platform-lab"`, and the full-text search probe
  searches `'data platform lab'`; a skipped Firestore write probe reads "needs --write-probes",
  an option of the lab's `gcp capabilities` command.
- `firestore.OPERATORS` spells two array operators `array-contains` and `array-contains-any`;
  google-cloud-firestore spells them with underscores and refuses these with its own
  `ValueError` before any request. Neither package filters with them.
- The Firestore write probe commits its batch outside `errors.guard`, so a failure there leaves
  `firestore_probes` as the client library's exception, unsanitised.
- `CapabilityReport.describe()` looks `bigquery` and `firestore` up in the provider registry:
  with nothing registered it raises the registry's `KeyError`, "Unknown provider 'bigquery';
  known: .". Without pyarrow, `TablePlan.parquet_bytes` lets `ModuleNotFoundError` through.
- The CLIs' `prog` strings, `data-platform-lab config` and `data-platform-lab tidb`, and every
  help text and message, including the `--dataset` example `gdp-resilience.wdi_observations` and
  the error without a resolver, "No source resolver is installed; the data-platform-lab entry
  point installs one."
- The configuration CLI's `providers` and `quota`, the choices of `quota --provider`, and the TiDB
  CLI's `capabilities`, `quota` and quota gate read the provider registry, as the lab's read the
  lab's. Until a deployment registers its providers, `providers` lists none and `quota` assesses
  nothing, and the TiDB commands raise the registry's `KeyError` for `tidb-starter`.
- The MongoDB CLI's `prog` string, `data-platform-lab mongodb`, its module docstring, which names
  it, and every help text and message.
- The MongoDB CLI's `capabilities`, `quota` and the quota gate of `publish --apply` read the
  provider registry, as the lab's read the lab's: with no `mongodb-atlas` registered they raise
  the registry's `KeyError` ("Unknown provider 'mongodb-atlas'; known: ." from `capabilities`,
  "Unknown provider 'mongodb-atlas' in measurements." from `quota` and the gate). On a local deployment, `publish --apply` raises "mongodb has no quota named
  'storage'." unless the registered `mongodb` provider declares that quota, which the lab's does
  not.
- A command's options can be abbreviated (`capabilities --wait 5`), because only the top-level
  parser sets `allow_abbrev=False`, and `publish --apply --batch-size 0` lets the publication's
  `ValueError` ("batch_size must be from 1 to 1000.") through instead of printing a JSON error.
- The Google CLIs' `prog` strings, `data-platform-lab gcp`, `data-platform-lab bigquery` and
  `data-platform-lab firestore`, the module docstring of `cli.google`, which names them, and every
  help text and message. As in the lab, the options of a subcommand still accept abbreviations
  (`health --serv bigquery`): `allow_abbrev=False` is set on the top-level parsers only.
- Billing fails closed, as in the lab: with billing enabled while `GCP_ALLOW_BILLING` is false
  (its default), every command that loads credentials stops before it touches a service; writes
  are refused while the billing state is unknown; and standard BigQuery mode needs
  `GCP_ALLOW_BILLING=true`. `quota_gate` refuses a publication while a required figure could not
  be measured ("Quota gate: storage could not be measured; hosted publication fails closed until
  it can be.").
- `gcp capabilities`, `gcp quota` and the quota gate of `bigquery publish --apply` and
  `firestore publish --apply` read the provider registry, as the lab's read the lab's. Until a
  deployment registers `bigquery` and `firestore`, they raise the registry's `KeyError`, which
  `run` lets through after closing every session.

## [0.1.0] - 2026-12-07

First version, extracted from `data-platform-lab` at commit
`d8ad4d5172dd04691b3c634fe0d9690c249b4dc3` (see [PROVENANCE.md](PROVENANCE.md)). Requires
`data-platform-core` 0.2.0 and DataExcept 1.2.0. The code uses only modules core already had
in 0.1.0; it pins 0.2.0 so that it installs next to the current core, because two Git tags of
one package cannot be installed together. Each driver is an optional extra (`s3`, `kafka`,
`postgresql`); the settings modules and the vector helpers need none.

### Added

- Object storage (`data_platform_connectors.object_storage`):
  - `local`: `normalize_key` and `LocalBlobStore`; `BlobStore`, `StoredObject` and
    `StorageKeyError` are re-exported from `data_platform_core.storage.store`;
  - `s3`: `S3BlobStore`, the S3-compatible adapter, with `from_boto3` behind the `s3` extra;
  - `selection`: `S3Storage`, `StorageConfigurationError` and the `--backend`, `--bucket`,
    `--endpoint-url`, `--region` and `--key-prefix` arguments;
  - `roles`: least-privilege storage roles, `resolve_object_store` and `describe_roles`;
  - `r2`: Cloudflare R2 endpoint, bucket, account and access-key rules.
- Streaming (`data_platform_connectors.streaming`):
  - `kafka`: `KafkaEventBroker`, the Kafka adapter of core's `EventBroker`, behind the `kafka`
    extra.
- Relational (`data_platform_connectors.relational`):
  - `tidb.settings`: TiDB Cloud Starter settings, one identity per role, mandatory verified TLS
    for remote hosts;
  - `postgresql.neon`: `neon_connection_urls` and `NeonEnvironmentError`;
  - `postgresql.run_metadata`: `PostgresRunStore`, the PostgreSQL adapter of core's `RunStore`,
    with `connect` behind the `postgresql` extra.
- Document (`data_platform_connectors.document`):
  - `mongodb.settings`: MongoDB connection settings, `client_options()` and the Atlas
    Administration API settings.
- Analytical (`data_platform_connectors.analytical`):
  - `motherduck.settings`: MotherDuck token, target, `md:` URIs and token expiry.
- Google Cloud (`data_platform_connectors.google`):
  - `settings`: Google Cloud project, BigQuery, Firestore, federation and inactive-service
    settings, and credential-like names in `.env.gcp`.
- `vector`: vector validation, exact cosine and L2 distances, exact nearest neighbours and
  deterministic synthetic vectors.
- The extras `s3` (`boto3 >=1.40,<2.0`), `kafka` (`confluent-kafka ==2.15.0`) and `postgresql`
  (`psycopg[binary] >=3.2,<4.0`), with the lab's constraints.
- Byte-equality tests frozen from the lab: object keys, local paths and temporary names,
  `S3Storage.to_dict()` and the role descriptions; every settings report and error, the
  connection options, Neon URL selection, synthetic vectors, distances and rankings; the
  run-metadata statements, parameters, JSON column payloads and advisory-lock keys, and the
  Kafka broker's calls on its client, with every outcome and error message.
- A dependency boundary test: the standard library, core and DataExcept everywhere; `boto3` and
  `botocore` only in `object_storage.s3`, `confluent_kafka` only in `streaming.kafka` and
  `psycopg` only in `relational.postgresql.run_metadata`; the settings modules and `vector` the
  standard library and core only; absolute imports only.
- CI on Python 3.11 to 3.14 (Linux, and Windows on 3.11 and 3.14) with a clean wheel install,
  without extras and with each of `s3`, `kafka` and `postgresql`, and a gitleaks secret scan.

### Differs from data-platform-lab

- **TiDB has no default database.** `relational.tidb.settings.DEFAULT_DATABASE` is `None`
  (the lab's is its own database name), so an unset `TIDB_DATABASE` is reported as missing.
  `DEFAULT_DATABASE` is still a module global read on every call, so the lab can set its own
  value and keep its behaviour byte for byte.

### Kept from data-platform-lab

- The MongoDB `appname` fallback and the MotherDuck `custom_user_agent` are still
  `data-platform-lab` in 0.1.x; the lab's tests and recorded client metadata depend on them.
