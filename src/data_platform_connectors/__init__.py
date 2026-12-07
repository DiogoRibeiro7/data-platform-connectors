"""Database and storage adapters for the data platform, organised by category.

``data_platform_connectors`` sits directly above ``data_platform_core``: it imports the Python
standard library, core and DataExcept, and each driver or cloud SDK only in the modules that
need it, as an optional extra. It never imports a higher platform package (lakehouse, access,
pipelines). Package ``__init__`` modules import nothing, so importing a category never loads a
driver.

* :mod:`~data_platform_connectors.object_storage` - the local filesystem and S3-compatible
  object stores, explicit S3 selection, least-privilege storage roles and the Cloudflare R2
  rules (``s3`` extra for the S3 client).
"""

__version__ = "0.1.0"

__all__ = ["__version__"]
