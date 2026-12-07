# Provenance

This repository starts with a fresh history
([ADR 0003](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0003-extraction-without-history-rewrite.md)).
Every extracted file comes from one commit of the source repository, whose full history stays
there unmodified.

- Source repository: <https://github.com/DiogoRibeiro7/data-platform-lab>
- Source commit: `d8ad4d5172dd04691b3c634fe0d9690c249b4dc3` (`main`, "Merge pull request #180
  from DiogoRibeiro7/refactor/parquet-row-reader", 2026-12-07)
- Licence: MIT, with the source repository's copyright notice ([LICENSE](LICENSE))
- Depends on: `data-platform-core` `v0.2.0`, whose 0.1.0 modules are unchanged. The lab modules
  this code imports from (`config/environment.py`, `config/errors.py`, `config/secrets.py`,
  `config/dotenv.py`, `config/hosts.py`, `broker/store.py`, `metadata/store.py`,
  `observability/__init__.py`, `observability/tracker.py`, and `tables.py`, which core added in
  0.2.0) are identical at the source commit to their core copies, apart from the package name.
  The provider registry also uses `data_platform_core.config.extensions`, new in core 0.2.0,
  whose code is the lab's `config/extensions.py`, and the provider model in
  `data_platform_core.config.providers`, whose code is lines 34-264 and 789-807 of the lab's
  `config/providers.py`.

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
| `data_platform_lab.config.tidb` | `data_platform_connectors.relational.tidb.settings` |
| `data_platform_lab.config.neon` | `data_platform_connectors.relational.postgresql.neon` |
| `data_platform_lab.config.mongodb` | `data_platform_connectors.document.mongodb.settings` |
| `data_platform_lab.config.motherduck` | `data_platform_connectors.analytical.motherduck.settings` |
| `data_platform_lab.config.gcp` | `data_platform_connectors.google.settings` |
| `data_platform_lab.vector` | `data_platform_connectors.vector` |
| `data_platform_lab.parquet_rows` | `data_platform_connectors.parquet` |
| `data_platform_lab.mysql.client`, `.mysql.types`, `.mysql.publication` | `data_platform_connectors.relational.mysql.client`, `.types`, `.publication` |
| `data_platform_lab.tables` | `data_platform_core.tables` |
| `data_platform_lab.config.environment`, `.config.errors`, `.config.secrets`, `.config.dotenv`, `.config.hosts` | `data_platform_core.config.environment`, `.config.errors`, `.config.secrets`, `.config.dotenv`, `.config.hosts` |
| `data_platform_lab.storage` (`BlobStore`, `StorageKeyError`, `StoredObject`) | `data_platform_core.storage.store`, re-exported by `object_storage.local` |
| `data_platform_lab.broker.store`, and `data_platform_lab.broker` for `BrokerMessage` and `EventBroker` | `data_platform_core.broker.store`, and `data_platform_core.broker` |
| `data_platform_lab.broker` for `KafkaEventBroker` | `data_platform_connectors.streaming.kafka` |
| `data_platform_lab.metadata` for `RunStore` | `data_platform_core.metadata` |
| `data_platform_lab.metadata` for `PostgresRunStore`, and `data_platform_lab.metadata.postgres` | `data_platform_connectors.relational.postgresql.run_metadata` |
| `data_platform_lab.observability` (`RunMetadata`) | `data_platform_core.observability` |
| `data_platform_lab.config.providers` for the provider model (`GB`, `GIB`, `Capability`, `Evidence`, `ProviderStatus`, `Quota`, `Provider`, `Measurement`, `Assessment`) | `data_platform_core.config.providers` |
| `data_platform_lab.config.extensions` (`ExtensionPoint`, `RegistryError`) | `data_platform_core.config.extensions` |

## Package: `src/data_platform_connectors`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `__init__.py` | - | new: package docstring (which lists the categories) and `__version__` |
| `py.typed` | - | new: PEP 561 marker |
| `object_storage/__init__.py` | - | new: docstring only; it imports none of its modules (the lab's `storage/__init__.py` imports the S3 adapter and stays in the lab) |
| `object_storage/local.py` | `python/src/data_platform_lab/storage/local.py` | slice: lines 1-4 and 6 (docstring, `from __future__`, the `pathlib` import) and 39-128 (`normalize_key`, `LocalBlobStore`), unchanged. Left out: lines 5 and 7 (`dataclasses` and `typing` imports) and 9-36 (`StorageKeyError`, `StoredObject`, `BlobStore`), which core 0.1.0 holds as `data_platform_core.storage.store`. Added: one comment line and the three explicit re-exports `from data_platform_core.storage.store import X as X`, so the classes are core's own |
| `object_storage/s3.py` | `python/src/data_platform_lab/storage/s3.py` | copied; also the `S3BlobStore` class docstring (line 61) cross-references `~data_platform_core.storage.store.BlobStore` instead of `~data_platform_lab.storage.BlobStore`. The module global `import_module`, `MAX_ATTEMPTS` and every error message are unchanged |
| `object_storage/selection.py` | `python/src/data_platform_lab/storage/config.py` | copied |
| `object_storage/roles.py` | `python/src/data_platform_lab/config/object_storage.py` | copied (`r2` imported as `cloudflare`; core imports grouped before connectors imports). `ROLES` and `CURATED_PREFIX` describe the lab's curated archive layout and are kept as they are |
| `object_storage/r2.py` | `python/src/data_platform_lab/config/cloudflare.py` | adapted: the docstring's permission-boundary paragraph (lines 11-15) is reworded to name no bucket and no longer points to the lab's `docs/configuration.md`; the code (lines 18-82) is unchanged |
| `streaming/__init__.py` | - | new: docstring only; it imports none of its modules (the lab's `broker/__init__.py` imports the Kafka adapter and stays in the lab) |
| `streaming/kafka.py` | `python/src/data_platform_lab/broker/kafka.py` | copied: the import of `BrokerMessage` (line 11) now names `data_platform_core.broker.store`, and Ruff moved it into the third-party group. The module global `import_module`, the producer and consumer configuration, the timeouts and every error message are unchanged |
| `relational/__init__.py`, `relational/postgresql/__init__.py`, `relational/tidb/__init__.py`, `relational/mysql/__init__.py`, `document/__init__.py`, `document/mongodb/__init__.py`, `analytical/__init__.py`, `analytical/motherduck/__init__.py`, `google/__init__.py` | - | new: a one-line docstring each, nothing else (the lab's `tidb`, `mysql`, `mongodb`, `motherduck` and `gcp` package `__init__` files, and the lab's `metadata/__init__.py`, which imports the PostgreSQL adapter, stay in the lab) |
| `relational/tidb/settings.py` | `python/src/data_platform_lab/config/tidb.py` | adapted. **`DEFAULT_DATABASE` (line 33) is `None` instead of `"data_platform_lab"`**, and gains a docstring: with no default, an unset `TIDB_DATABASE` is appended to `missing`, like every other required setting (lines 177-179 gain that branch before the unchanged validation), and the final `assert` (line 217) also checks the database. The module docstring adds one sentence saying `TIDB_DATABASE` is required unless `DEFAULT_DATABASE` is set. `DEFAULT_DATABASE` is still read at call time, so the lab can set its own value. Every other line, error message and module global is unchanged, including the `is_loopback as is_loopback` re-export |
| `relational/mysql/client.py` | `python/src/data_platform_lab/mysql/client.py` | copied: the import of `TidbSettings` (line 31) now names `data_platform_connectors.relational.tidb.settings`. The module global `import_module`, the read-only statement check, the SQL the client sends, the connection arguments and every error message are unchanged. Kept deliberately: the PyMySQL `program_name` `"data-platform-lab"` (line 253), which the lab's tests and the session metadata TiDB has recorded depend on, and the missing-driver message "PyMySQL is not installed (poetry install --extras tidb)" (line 237), raised as a `MySQLError` and naming the lab's extra |
| `relational/mysql/types.py` | `python/src/data_platform_lab/mysql/types.py` | copied byte-for-byte (it imports no lab module) |
| `relational/mysql/publication.py` | `python/src/data_platform_lab/mysql/publication.py` | copied: the four import lines (26-29) now name `data_platform_core.tables` and the `data_platform_connectors` modules; Ruff moved the core import into the third-party group and wrapped the client import, so they are lines 26-35. `LEDGER`, `MAX_ATTEMPTS`, `LEDGER_DDL`, the table names, the SQL and every error message are unchanged, including the "(tidb cleanup)" advice (line 248). `read_parquet_rows` is still re-exported |
| `relational/postgresql/neon.py` | `python/src/data_platform_lab/config/neon.py` | adapted: the docstring sentence that named the lab's ONS publication and dataset-service CLIs (line 3) is reworded; the code (lines 7-37) is unchanged |
| `relational/postgresql/run_metadata.py` | `python/src/data_platform_lab/metadata/postgres.py` | copied: the import of `RunMetadata` (line 16) now names `data_platform_core.observability`, and Ruff moved it into the third-party group. The module global `import_module`, the SQL text, the advisory-lock query and key, the JSON column serialisation and every error message are unchanged |
| `document/mongodb/settings.py` | `python/src/data_platform_lab/config/mongodb.py` | copied. The `appname` fallback `"data-platform-lab"` (line 137) is kept deliberately: the lab's tests and the client metadata Atlas has recorded depend on it |
| `analytical/motherduck/settings.py` | `python/src/data_platform_lab/config/motherduck.py` | copied. The `custom_user_agent` `"data-platform-lab"` (line 88) is kept deliberately: the lab's tests and the user agent MotherDuck has recorded depend on it |
| `google/settings.py` | `python/src/data_platform_lab/config/gcp.py` | copied |
| `vector.py` | `python/src/data_platform_lab/vector.py` | adapted: the docstring's example (line 5) cross-referenced the lab's TiDB vector module by its lab path; it now says "the TiDB vector module". The code (lines 8-92) is unchanged, including the default seed `"dpl"` |
| `providers/__init__.py` | - | new: docstring only; it imports none of its modules |
| `providers/registry.py` | `python/src/data_platform_lab/config/providers.py` | slice and new: `provider`, `providers_for` and `assess` (lines 744-786) are copied byte-for-byte. The `PROVIDERS` they read is here a live, read-only view of a registry that a deployment fills with `install_providers`, and reading it first runs the loaders of the `REGISTRATIONS` extension point; in the lab it is the dictionary of the lab's own providers (lines 288-741), which stays in the lab. The provider model they use is core's (see the mapping above). New: the module docstring, `REGISTRATIONS`, `install_providers`, `registry` and the view |
| `providers/documented.py` | `python/src/data_platform_lab/config/providers.py` | adapted: the documentation URLs (lines 267-276) are copied unchanged, and one profile is derived from each of the seven hosted providers with documented quotas (lines 289-568 and 584-695), field by field as listed below. New: the module docstring, `_profile`, `PROFILES` and `drift` |
| `parquet.py` | `python/src/data_platform_lab/parquet_rows.py` | copied: the import of `PublicationError` and `Row` (line 17) names `data_platform_core.tables`, and so does the docstring's cross-reference (line 6). The module global `import_module` and every error message are unchanged |

### Documented profiles: what is public and what stays with the deployment

The lab's registry mixes vendor facts with facts about the lab's deployment. Each field of the
seven profiles in `providers/documented.py` was decided as follows:

| Lab field | In the profile | Why |
|---|---|---|
| `provider_id` | copied | It names the vendor's offering, not a resource, and a deployment's provider shares the ID of its profile. |
| `supplier`, `category`, `engine` | copied | Vendor facts. |
| `quotas` | copied unchanged and in the lab's order: metric, limit (as the same expression, so `0.5 * GB` stays a float), unit, period, scope, source and note | The vendors' documented free tiers; every source is a vendor page, and every note restates what that page says. |
| `service` | the vendor's service only. Unchanged for `cloudflare-r2`, `neon` and `tidb-starter`; without the cluster name for `mongodb-atlas`, the database name for `motherduck`, the dataset name and location for `bigquery`, and the database ID, location and edition for `firestore` (whose plan names the edition) | Resource names and locations describe the deployment. |
| `plan` | the vendor's plan only. Unchanged for `cloudflare-r2`, `neon` and `mongodb-atlas`; `Starter` without the $0 spending limit, `Lite` without the plan check on every write, `BigQuery Sandbox` and `Free quota, Standard edition` without the billing state and its checks | Spending limits, checks and billing decisions are the deployment's. |
| `capabilities` | `verified` becomes `documented`; `documented` and `unsupported` are unchanged. The comments recording each verification run are left out; two comments keep the vendor facts behind the BigQuery and Firestore evidence | `verified` is the evidence of the deployment's own probes. Each verified capability is a feature the vendor documents for that plan. |
| `docs` | the vendor's main free-tier page, which is one of the profile's quota sources | The lab's documentation pages describe its deployment. |
| `env_file`, `spending_guard`, `auth`, `credential_references` | `None`, `""`, `""` and `()` | The deployment's settings files, spending policy, authentication and setting names. Some spending guards restate a vendor's billing terms, but the field as a whole is the deployment's policy. |
| `status` | `inactive` | The deployment's decision. A profile is documentation that nothing has contacted, and an inactive provider offers no capability until a deployment sets its own status. |

Left in the lab: the `PROVIDERS` dictionary itself, which is the choice of providers; the
`mongodb` provider (lines 569-583), a local disposable server with no vendor plan or quota; the
`gcs`, `biglake` and `pubsub` providers (lines 696-740), which are not provisioned, have no
documented quota and whose plans record the deployment's decision; and `_GCP_AUTH`,
`_GCP_IDENTITIES` and `_GCP_GUARD` (lines 277-286). `drift` encodes the table: a deployment's
provider may raise `documented` to `verified` and append its own details to the service and the
plan after a space, and every other public field must equal the profile's.

## Tests: `tests`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `test_object_storage_local.py` | `python/tests/test_storage_local.py` | copied: the one import line now names `data_platform_connectors.object_storage.local` (wrapped by Ruff) |
| `test_object_storage_s3.py` | `python/tests/test_storage_s3.py` | slice: lines 1-171 (the in-memory S3 client and the adapter tests), with the imports rewritten (`BlobStore` from `object_storage.local`, `S3BlobStore` from `object_storage.s3`) and the `import_module` patch target now `data_platform_connectors.object_storage.s3.import_module`. Left out: lines 172-191, the three storage CLI tests (`run_storage_smoke`, `_build_parser`), and the imports only they used (`pathlib.Path`, `LocalBlobStore`, `storage.cli`); the CLI stays in the lab |
| `test_object_storage_roles.py` | `python/tests/test_config_object_storage.py` | adapted: imports rewritten as in the mapping above (`r2` imported as `cloudflare`); the two `from_boto3` patch targets now name `data_platform_connectors.object_storage.s3`; neutral fixtures replace the lab's real bucket names (`example-curated` at lines 32, 47, 149, 198 and 221; `example-mirror` at line 84). Nothing else changed |
| `test_object_storage_selection.py` | `python/tests/test_ons_pay_s3_storage.py`, `python/tests/test_registry_fetch.py` | adapted and new: `test_invalid_location_configuration_is_rejected_without_echoing_values` is lines 217-245 of the first file, with the `SECRET` placeholder of line 38 of the second, plus two assertions (the exact message, and that the original error is suppressed); the argument, opening and valid-location tests are new (the rest of that file tests a lab pipeline) |
| `test_object_storage_s3_client.py` | - | new: the arguments `from_boto3` passes to `botocore.config.Config` and `boto3.client`, and a real client built offline when the `s3` extra is installed |
| `test_streaming_kafka.py` | `python/tests/test_broker_kafka.py` | copied: the one import line now imports `BrokerMessage` and `EventBroker` from `data_platform_core.broker` and `KafkaEventBroker` from `data_platform_connectors.streaming.kafka`. Its fixtures were already neutral (`localhost:9092`, `events`) |
| `test_relational_postgresql_run_metadata.py` | `python/tests/test_metadata_postgres.py` | copied: the two import lines now import `RunStore` from `data_platform_core.metadata`, `RunMetadata` from `data_platform_core.observability` and `PostgresRunStore` from `data_platform_connectors.relational.postgresql.run_metadata`; the three `import_module` patch targets name that module (one call wrapped by Ruff). Its fixtures were already neutral (`localhost` DSNs, `demo`) |
| `test_relational_tidb_settings.py` | `python/tests/test_config_tidb.py` | adapted: imports rewritten (the `settings` module is also imported, to patch `DEFAULT_DATABASE`); neutral fixtures (`example-region-1` for the region at lines 21, 76 and 159; `example_db` for the database at lines 45 and 72). `test_defaults_without_port_or_database` (lines 152-155) asserted the lab's default database; it now sets a module default and asserts that one is used and has no source. New: without a default the database is missing (with the unchanged message), nothing set names it between the host and the credentials, a configured database wins over a module default, and a module default is validated like the setting |
| `test_relational_mysql_client.py` | `python/tests/test_mysql_client.py` | adapted: imports rewritten (`client_module` is `data_platform_connectors.relational.mysql.client`, so the `import_module` patches follow it); neutral fixtures: the identifier `observations__0123456789ab` (line 192) replaces the lab's published table name and `example-region-1` (line 237) the region. `test_connector_passes_tls_and_timeouts` asserted the lab's default database; with no default here the `_reader_settings` environment also sets `TIDB_DATABASE=example_db` (line 237) and the test expects `example_db` (line 257). Nothing else changed |
| `test_relational_mysql_publication.py` | `python/tests/test_mysql_publication.py` | adapted: imports rewritten; the two pyarrow imports (lines 10-11) carry `# type: ignore[import-untyped]`, as in the lab's `gcp_fakes.py`, because this repository type-checks its tests and pyarrow ships no type information; neutral fixtures: the Parquet hash `PARQUET` (line 29) is `"0123456789abcdef" * 4` instead of the hash of the file the lab published, the dataset `example-dataset.observations` and table `observations` (lines 46-47) replace the lab's, and the expected table names follow (lines 135 and 169-171). It holds `test_read_parquet_rows`, the lab's only test of the Parquet row reader. Nothing else changed |
| `test_relational_postgresql_neon.py` | `python/tests/test_config_neon.py` | slice: lines 15-24 (`SECRET`, `test_reads_only_database_urls`) copied; the parametrised error test (lines 27-46) keeps its cases and its `neon_connection_urls` half, renamed, plus two assertions (a `ValueError`, context suppressed). Left out, staying with the lab's serving CLIs: the `publish_cli` comparison and `test_service_cli_rejects_an_unreadable_file_without_connecting` (lines 49-56), and their imports. The module docstring is reworded |
| `test_document_mongodb_settings.py` | `python/tests/test_config_mongodb.py` | adapted: imports rewritten; neutral fixtures: the host `example-cluster.ab12cd.mongodb.net` (line 19), the cluster `example-cluster` (lines 40, 77 and 195) and the database `example_db` (lines 42, 75, 92, 93 and 171). Nothing else changed |
| `test_analytical_motherduck_settings.py` | `python/tests/test_config_motherduck.py` | adapted: imports rewritten; the database `example_db` replaces the lab's name in all 15 places (lines 26, 55, 71-72, 103, 122-123, 129, 135, 138, 141-144 and 156). Nothing else changed |
| `test_google_settings.py` | `python/tests/test_config_gcp.py` | adapted: imports rewritten; the expectations follow the neutral fixtures of `gcp_fakes.py` (lines 34, 36, 38 and 66); the other project's service account (line 126) and the personal e-mail example (line 130) are neutral addresses. Nothing else changed |
| `gcp_fakes.py` | `python/tests/gcp_fakes.py` | slice: lines 17-35 (the identifiers and `ENVIRON`) with obviously fake values for the project ID, project number, service account, workload identity pool and provider, the BigQuery dataset and both locations; a new docstring. Left out: `TOKEN` (line 16) and the Google client stand-ins (lines 38 onwards), which come with the Google adapters |
| `test_vector.py` | `python/tests/test_tidb_vector.py` | slice and new: `test_distances_and_exact_ranking` (lines 51-63) copied; `test_synthetic_vectors_are_deterministic_and_float32_exact` (lines 33-41) checks float32 exactness with a local `struct` round trip instead of TiDB's `float32`; `test_invalid_vectors_are_rejected` (lines 21-24) calls `validate` instead of TiDB's `vector_literal`. New: valid vectors, dimension and count bounds, the all-zero draw fallback and distance dispatch. The literal and SQL tests stay with the lab's `tidb/vector.py` |
| `test_lab_compatibility.py` | - | new: byte-equality with the lab. Expected values were computed by running the lab's code at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and frozen: `normalize_key` on 39 inputs, `S3BlobStore` key prefixes, `_remote_key` and `_location`, the `LocalBlobStore` files, directories, temporary names and listings, `S3Storage.to_dict()` and its job-file serialization, and the `describe()` and `describe_roles()` reports. Extended for the provider settings and vector helpers by running the shared case code (pasted verbatim into the test) against the lab's modules: every settings `describe()` and `ConfigurationError.describe()` for representative environments (TiDB, MongoDB, the Atlas API, MotherDuck, Google Cloud), files-and-override layering, the MongoDB `client_options()` and URI (password replaced by a placeholder), the MotherDuck URIs and connection config (token replaced), token expiry, Neon URL selection and errors, `synthetic_vectors` (values and SHA-256 digests), validation errors, cosine and L2 distances, and `nearest` rankings and ties. The TiDB cases without `TIDB_DATABASE` are compared in lab mode, with `DEFAULT_DATABASE` set to the lab's value, and separately shown to report the database missing with the public default. Added with the streaming and run-metadata modules, the same way: the log of every call `PostgresRunStore` and `KafkaEventBroker` make on recording stand-ins for psycopg and confluent-kafka, with every outcome and error message, in 62 cases, plus the five statements, the JSON column payloads, the advisory-lock keys and the produced messages. Added with the provider registry, the same way: with the lab's `PROVIDERS` replaced by five obviously fictional providers of every shape (inactive, local, unverified, without quotas, with and without notes, `unsupported` and explicit `unknown` evidence), the provider report, the `providers_for` listing of every capability, lookups and the `assess` output or error for each set of measurements (none, a sweep of ratios and bases over every quota, and nine invalid sets), reproduced here by registering the same providers directly and through a loader; and, over the lab's own registry, the public vendor facts of its providers with quotas and the same assessments (successful ones as their count and the SHA-256 of their JSON), reproduced here by the documented profiles alone and with four quota-less providers among them. The rest of the lab's provider report describes its deployment and is not frozen here. Added with the Parquet reader and the MySQL modules, the same way, in 93 cases: `mysql_type` (plain and key columns) and `family` on the logical and server types, the identifier, value, sanitising and read-only helpers, the arguments `pymysql.connect` receives (TLS context settings rather than the object), every call, statement, parameter, outcome and sanitised error of `MySQLClient` against a recording stand-in for PyMySQL, publication plans, table and ledger names, DDL, inserts, verification, receipts, retries and refusals against an in-memory database, the ledger and table statements, and the rows and errors of `read_parquet_rows` on small Parquet files written by pyarrow. The scenario code in the test is the code that was run against the lab |
| `test_dependency_boundary.py` | - | new, after core's: standard library, core and DataExcept everywhere; `boto3` and `botocore` only in `object_storage.s3`, `confluent_kafka` only in `streaming.kafka`, `psycopg` only in `relational.postgresql.run_metadata`, `pyarrow` only in `parquet`, `pymysql` only in `relational.mysql.client`; the settings modules, `vector`, `relational.mysql.types` and the `providers` modules import the standard library and core only, and `relational.mysql.publication` no driver; the lab, the higher layers, the deployment package and relative imports refused |
| `test_package.py` | - | new, after core's: version, distribution requirements and extras, every module imports with and without `boto3`, without each of `confluent_kafka` and `psycopg` (the adapter names the missing one) and with no driver at all, no driver loaded at import, `__init__` modules import nothing, the contract classes are core's, the provider registry and profiles use core's provider model and extension point, and the real drivers checked offline when installed. Extended for the `parquet` and `mysql` extras: their requirement strings, every module imports without them, the lab's errors without PyMySQL (`MySQLError`) and pyarrow (`ModuleNotFoundError`), PyMySQL accepting every argument the connector passes (a deferred connection that never opens), pyarrow writing a file the reader reads, and the table contract the publication and the reader use being core's |
| `test_providers_registry.py` | - | new: every lookup (the view's reads, `registry`, `provider`, `providers_for`, `assess`) runs pending loaders first and a loader added later runs before the next lookup; providers keep their first registration order; a conflicting or mis-keyed registration fails with its message and registers nothing, also when a loader makes it; equal registrations are no-ops; the view is read-only and live and a snapshot is not; an empty registry; concurrent registration |
| `test_providers_documented.py` | `python/tests/test_config_providers.py` | new, with one adapted test: `test_every_quota_and_the_docs_cite_a_vendor_page` extends `test_every_quota_cites_a_source` (lines 185-189) to the profiles and their `docs`. New: order and keys, empty deployment fields, no deployment names, read-only profiles, importing registers nothing, profiles registered as they are offer nothing, and `drift` for every kind of difference |

## Repository files

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `LICENSE` | `LICENSE` | copied unchanged (bootstrap commit) |
| `.gitignore` | - | bootstrap commit, unchanged |
| `.github/workflows/secret-scan.yml` | `.github/workflows/secret-scan.yml` | adapted, identical to `data-platform-core` v0.1.0: the push fallback scans the whole history when there is no parent commit |
| `.gitleaks.toml` | `.gitleaks.toml` | adapted: default rules only, as in `data-platform-core`; the lab's allowlist covers `.env` templates, which this repository does not have |
| `pyproject.toml` | `python/pyproject.toml` | adapted: same Poetry, pytest, Ruff and mypy settings and the same `boto3`, `confluent-kafka`, `psycopg` (with `binary`), `DataExcept`, `pytest`, `ruff` and `mypy` constraints; new name, the core dependency, and the drivers as the optional `s3`, `kafka` and `postgresql` extras. Then `pymysql` (the lab's `>=1.1,<2.0`) as the `mysql` extra and `pyarrow` as the `parquet` extra; the lab has no direct pyarrow constraint and gets it through pyiceberg's `pyarrow` extra, which requires `>=17.0.0`, so that is the constraint here |
| `.github/workflows/ci.yml`, `README.md`, `CHANGELOG.md`, `PROVENANCE.md`, `poetry.lock` | - | new (`ci.yml` and the documents follow `data-platform-core` v0.1.0) |
