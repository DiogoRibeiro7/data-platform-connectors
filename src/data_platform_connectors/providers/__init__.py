"""Provider registry and documented provider profiles.

* :mod:`~data_platform_connectors.providers.registry` - the registry a deployment fills with its
  own providers through ``install_providers``, and the lookups that read it (``PROVIDERS``,
  ``registry``, ``provider``, ``providers_for`` and ``assess``);
* :mod:`~data_platform_connectors.providers.documented` - the vendors' documented free-tier
  profiles: services, plans, capabilities, quotas and their sources.

The provider model itself is :mod:`data_platform_core.config.providers`. This package imports
none of its modules: import the module you need.
"""
