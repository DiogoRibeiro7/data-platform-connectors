"""Database and storage adapters for the data platform, organised by category.

``data_platform_connectors`` sits directly above ``data_platform_core``: it imports the Python
standard library, core and DataExcept, and each driver or cloud SDK only in the modules that
need it, as an optional extra. It never imports a higher platform package (lakehouse, access,
pipelines). Package ``__init__`` modules import nothing, so importing a category never loads a
driver.

* :mod:`~data_platform_connectors.object_storage` - the local filesystem and S3-compatible
  object stores, explicit S3 selection, least-privilege storage roles and the Cloudflare R2
  rules (``s3`` extra for the S3 client);
* :mod:`~data_platform_connectors.streaming` - the Kafka event broker (``kafka`` extra for the
  confluent-kafka client);
* :mod:`~data_platform_connectors.relational` - TiDB settings (``relational.tidb.settings``),
  the MySQL-protocol client, column types and Parquet publication (``relational.mysql``,
  ``mysql`` extra for PyMySQL), Neon PostgreSQL URLs (``relational.postgresql.neon``) and the
  PostgreSQL run-metadata store (``relational.postgresql.run_metadata``, ``postgresql`` extra
  for psycopg);
* :mod:`~data_platform_connectors.relational.tidb` - TiDB vector SQL, identity provisioning,
  capability probes and quota figures, over the MySQL client and with no extra of their own;
* :mod:`~data_platform_connectors.document` - store-independent document publication
  (``document.publication``), MongoDB settings (``document.mongodb.settings``), the MongoDB
  document store (``document.mongodb.store``, ``mongodb`` extra for PyMongo), the Atlas
  Administration API client (``document.mongodb.atlas``), the capability probes
  (``document.mongodb.capabilities``) and the quota figures (``document.mongodb.quota``);
* :mod:`~data_platform_connectors.analytical` - MotherDuck settings
  (``analytical.motherduck.settings``), the analytical engine over local DuckDB and MotherDuck
  (``analytical.engine``, ``duckdb`` extra), the MotherDuck account check and reconciled
  table publication (``analytical.motherduck.account`` and ``.publication``, ``motherduck``
  extra for the Arrow tables), and the MotherDuck capability probes and quota figures
  (``analytical.motherduck.capabilities`` and ``.quota``);
* :mod:`~data_platform_connectors.google` - Google Cloud project, BigQuery, Firestore and
  federation settings (``google.settings``);
* :mod:`~data_platform_connectors.parquet` - the contract-checked Parquet row reader
  (``parquet`` extra for pyarrow);
* :mod:`~data_platform_connectors.vector` - provider-neutral vector validation, exact
  distances and deterministic synthetic vectors;
* :mod:`~data_platform_connectors.providers` - the provider registry a deployment fills with
  its own providers (``providers.registry``) and the vendors' documented free-tier profiles
  (``providers.documented``).

The settings modules validate configuration without connecting and need no extra, and so do
the provider modules.
"""

__version__ = "0.2.0"

__all__ = ["__version__"]
