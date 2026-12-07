# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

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
