"""Provider registry: the providers a deployment registers, and the lookups that read them.

The provider model (capabilities, evidence, quotas, measurements and the threshold policy) is
:mod:`data_platform_core.config.providers`. This module defines no provider. A deployment
registers its own :class:`~data_platform_core.config.providers.Provider` instances with
:func:`install_providers`: which providers it uses, their status, the evidence its probes
verified, its spending guards and the names of its settings are its own decisions.
:mod:`data_platform_connectors.providers.documented` holds the vendors' documented profiles
that it may start from.

A deployment usually registers its providers in a loader of :data:`REGISTRATIONS` that its
composition root adds (see :class:`~data_platform_core.config.extensions.ExtensionPoint`), so
that no lookup depends on which module happened to be imported first. Every lookup runs the
pending loaders first: reading :data:`PROVIDERS`, and calling :func:`registry`,
:func:`provider`, :func:`providers_for` and :func:`assess`.

Providers keep the order in which they were first registered, and reports and assessments
list them in that order.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable, Iterator, Mapping
from types import MappingProxyType

from data_platform_core.config.extensions import ExtensionPoint, RegistryError
from data_platform_core.config.providers import (
    Assessment,
    Capability,
    Evidence,
    Measurement,
    Provider,
    ProviderStatus,
)

REGISTRATIONS = ExtensionPoint("provider registrations")
"""Loaded before every lookup of the registered providers."""

_lock = threading.Lock()
_registered: dict[str, Provider] = {}


def install_providers(providers: Mapping[str, Provider]) -> None:
    """Register a deployment's providers, keyed by provider ID, in the mapping's order.

    Registering an equal provider under the same ID again is a no-op, so a loader may run more
    than once. A key that is not its provider's ID, or a provider ID already registered with a
    different definition, raises :class:`~data_platform_core.config.extensions.RegistryError`
    and registers nothing.
    """
    staged = dict(providers)
    for key, item in staged.items():
        if key != item.provider_id:
            raise RegistryError(
                f"Provider {item.provider_id!r} cannot be registered under {key!r}: "
                "the key must be its provider ID."
            )
    with _lock:
        for provider_id, item in staged.items():
            known = _registered.get(provider_id)
            if known is not None and known != item:
                raise RegistryError(
                    f"Provider {provider_id!r} is already registered with a different definition."
                )
        for provider_id, item in staged.items():
            _registered.setdefault(provider_id, item)


def registry() -> Mapping[str, Provider]:
    """Return a read-only snapshot of the registered providers, keyed by provider ID.

    The snapshot does not change when providers are registered later; :data:`PROVIDERS` does.
    """
    REGISTRATIONS.load()
    with _lock:
        return MappingProxyType(dict(_registered))


class _RegisteredProviders(Mapping[str, Provider]):
    """The registry as a live, read-only mapping that loads registrations before every read."""

    __slots__ = ()

    def __getitem__(self, provider_id: str) -> Provider:
        REGISTRATIONS.load()
        with _lock:
            return _registered[provider_id]

    def __iter__(self) -> Iterator[str]:
        REGISTRATIONS.load()
        with _lock:
            return iter(tuple(_registered))

    def __len__(self) -> int:
        REGISTRATIONS.load()
        with _lock:
            return len(_registered)

    def __repr__(self) -> str:
        return f"<registered providers: {', '.join(self) or 'none'}>"


PROVIDERS: Mapping[str, Provider] = _RegisteredProviders()
"""Every registered provider, keyed by provider ID: a live, read-only view of the registry."""


def provider(provider_id: str) -> Provider:
    """Return a registered provider or fail with the known identifiers."""
    try:
        return PROVIDERS[provider_id]
    except KeyError:
        known = ", ".join(sorted(PROVIDERS))
        raise KeyError(f"Unknown provider {provider_id!r}; known: {known}.") from None


def providers_for(capability: Capability) -> list[tuple[str, Evidence]]:
    """List active providers offering a capability, best evidence first (inactive excluded)."""
    order = {Evidence.VERIFIED: 0, Evidence.DOCUMENTED: 1}
    offered = [
        (item.provider_id, item.evidence(capability))
        for item in PROVIDERS.values()
        if item.evidence(capability) in order and item.status is not ProviderStatus.INACTIVE
    ]
    return sorted(offered, key=lambda pair: (order[pair[1]], pair[0]))


def assess(measurements: Iterable[Measurement]) -> list[Assessment]:
    """Assess every documented quota; quotas without a measurement stay ``unknown``."""
    indexed: dict[tuple[str, str], Measurement] = {}
    for item in measurements:
        if item.provider_id not in PROVIDERS:
            raise KeyError(f"Unknown provider {item.provider_id!r} in measurements.")
        quotas = {quota.metric: quota for quota in PROVIDERS[item.provider_id].quotas}
        quota = quotas.get(item.metric)
        if quota is None:
            raise KeyError(f"{item.provider_id} has no quota named {item.metric!r}.")
        if item.unit != quota.unit:
            raise ValueError(f"{item.provider_id} {item.metric} must be measured in {quota.unit}.")
        if item.value is not None and item.value < 0:
            raise ValueError(f"{item.provider_id} {item.metric} cannot be negative.")
        key = (item.provider_id, item.metric)
        if key in indexed:
            raise ValueError(f"Duplicate measurement for {item.provider_id} {item.metric}.")
        indexed[key] = item
    return [
        Assessment(item.provider_id, quota, indexed.get((item.provider_id, quota.metric)))
        for item in PROVIDERS.values()
        for quota in item.quotas
    ]
