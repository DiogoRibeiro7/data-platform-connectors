# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

The provider registry and the documented provider profiles, extracted from `data-platform-lab`
at the same source commit (see [PROVENANCE.md](PROVENANCE.md)). They use
`data_platform_core.config.extensions`, new in core 0.2.0, which this package already requires.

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
- The dependency boundary test covers `providers`: the standard library and core only.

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
