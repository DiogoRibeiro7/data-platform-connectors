"""Object storage: the filesystem and S3-compatible adapters of the core ``BlobStore`` contract.

* :mod:`~data_platform_connectors.object_storage.local` - ``normalize_key`` and
  ``LocalBlobStore``; re-exports the contract from :mod:`data_platform_core.storage.store`;
* :mod:`~data_platform_connectors.object_storage.s3` - ``S3BlobStore`` (``s3`` extra for
  :meth:`~data_platform_connectors.object_storage.s3.S3BlobStore.from_boto3`);
* :mod:`~data_platform_connectors.object_storage.selection` - ``S3Storage``, an explicit,
  credential-free S3 location, and its command-line arguments;
* :mod:`~data_platform_connectors.object_storage.roles` - least-privilege storage roles
  resolved from canonical setting names;
* :mod:`~data_platform_connectors.object_storage.r2` - Cloudflare R2 endpoint, bucket and key
  rules.

This package imports none of them: import the module you need.
"""
