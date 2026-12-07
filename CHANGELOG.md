# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

Provider settings and vector helpers (no new dependency or extra), and the Kafka event broker
and the PostgreSQL run-metadata store (each with a new optional extra), extracted from
`data-platform-lab` at the same commit, `d8ad4d5172dd04691b3c634fe0d9690c249b4dc3` (see
[PROVENANCE.md](PROVENANCE.md)).

### Added

- `relational.tidb.settings`: TiDB Cloud Starter settings, one identity per role, mandatory
  verified TLS for remote hosts.
- `relational.postgresql.neon`: `neon_connection_urls` and `NeonEnvironmentError`.
- `document.mongodb.settings`: MongoDB connection settings, `client_options()` and the Atlas
  Administration API settings.
- `analytical.motherduck.settings`: MotherDuck token, target, `md:` URIs and token expiry.
- `google.settings`: Google Cloud project, BigQuery, Firestore, federation and inactive-service
  settings, and credential-like names in `.env.gcp`.
- `vector`: vector validation, exact cosine and L2 distances, exact nearest neighbours and
  deterministic synthetic vectors.
- Byte-equality tests frozen from the lab for every settings report and error, the connection
  options, Neon URL selection, synthetic vectors, distances and rankings; the dependency boundary
  test now also requires these modules to import the standard library and core only.
- Streaming (`data_platform_connectors.streaming`):
  - `kafka`: `KafkaEventBroker`, the Kafka adapter of core's `EventBroker`, extracted from the
    lab's `broker/kafka.py`.
- Relational (`data_platform_connectors.relational`):
  - `postgresql.run_metadata`: `PostgresRunStore`, the PostgreSQL adapter of core's `RunStore`,
    extracted from the lab's `metadata/postgres.py`.
- The `kafka` extra (`confluent-kafka ==2.15.0`) and the `postgresql` extra
  (`psycopg[binary] >=3.2,<4.0`), the lab's constraints.
- Byte-equality tests frozen from the lab: the run-metadata statements, parameters, JSON column
  payloads and advisory-lock keys, and the Kafka broker's calls on its client, with every
  outcome and error message.
- The dependency boundary allows `confluent_kafka` only in `streaming.kafka` and `psycopg` only
  in `relational.postgresql.run_metadata`.
- CI wheel checks with the `kafka` and with the `postgresql` extra.

### Differs from data-platform-lab

- **TiDB has no default database.** `relational.tidb.settings.DEFAULT_DATABASE` is `None`
  (the lab's is its own database name), so an unset `TIDB_DATABASE` is reported as missing.
  `DEFAULT_DATABASE` is still a module global read on every call, so the lab can set its own
  value and keep its behaviour byte for byte.

### Kept from data-platform-lab

- The MongoDB `appname` fallback and the MotherDuck `custom_user_agent` are still
  `data-platform-lab` in 0.1.x; the lab's tests and recorded client metadata depend on them.

## [0.1.0] - unreleased

First version, extracted from `data-platform-lab` at commit
`d8ad4d5172dd04691b3c634fe0d9690c249b4dc3` (see [PROVENANCE.md](PROVENANCE.md)). Requires
`data-platform-core` 0.1.0 and DataExcept 1.2.0.

### Added

- Object storage (`data_platform_connectors.object_storage`):
  - `local`: `normalize_key` and `LocalBlobStore`; `BlobStore`, `StoredObject` and
    `StorageKeyError` are re-exported from `data_platform_core.storage.store`;
  - `s3`: `S3BlobStore`, the S3-compatible adapter, with `from_boto3` behind the `s3` extra;
  - `selection`: `S3Storage`, `StorageConfigurationError` and the `--backend`, `--bucket`,
    `--endpoint-url`, `--region` and `--key-prefix` arguments;
  - `roles`: least-privilege storage roles, `resolve_object_store` and `describe_roles`;
  - `r2`: Cloudflare R2 endpoint, bucket, account and access-key rules.
- The `s3` extra (`boto3 >=1.40,<2.0`).
- Byte-equality tests frozen from the lab: object keys, local paths and temporary names,
  `S3Storage.to_dict()` and the role descriptions.
- A dependency boundary test: the standard library, core and DataExcept everywhere, `boto3` and
  `botocore` only in `object_storage.s3`, absolute imports only.
- CI on Python 3.11 to 3.14 (Linux, and Windows on 3.11 and 3.14) with a clean wheel install,
  without extras and with `s3`, and a gitleaks secret scan.
