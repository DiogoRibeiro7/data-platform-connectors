"""Provider registry: loaders run before lookups, conflicts fail loudly, the view is live.

Every test starts from an empty registry without loaders and registers fictional providers.
"""

from __future__ import annotations

import threading
from collections.abc import Callable, Mapping, MutableMapping
from dataclasses import replace
from types import MappingProxyType
from typing import Any, cast

import pytest
from data_platform_core.config import providers as core
from data_platform_core.config.extensions import ExtensionPoint, RegistryError

from data_platform_connectors.providers import registry
from data_platform_connectors.providers.registry import (
    PROVIDERS,
    assess,
    install_providers,
    provider,
    providers_for,
)

EXAMPLE = core.Provider(
    provider_id="example-a",
    supplier="Example Cloud",
    service="Example object storage",
    plan="Example free tier",
    env_file=None,
    capabilities={core.Capability.OBJECT_STORAGE: core.Evidence.DOCUMENTED},
    quotas=(
        core.Quota(
            "storage", 10 * core.GB, "bytes", "month", "account", "https://example.invalid/pricing"
        ),
    ),
    spending_guard="Example guard.",
    docs="https://example.invalid/docs",
)


@pytest.fixture(autouse=True)
def point(monkeypatch: pytest.MonkeyPatch) -> ExtensionPoint:
    """An empty registry whose extension point has no loaders; restored after the test."""
    point = ExtensionPoint("test providers")
    monkeypatch.setattr(registry, "REGISTRATIONS", point)
    monkeypatch.setattr(registry, "_registered", {})
    return point


def _example(provider_id: str, **changes: Any) -> core.Provider:
    return replace(EXAMPLE, provider_id=provider_id, **changes)


def _by_id(*items: core.Provider) -> dict[str, core.Provider]:
    return {item.provider_id: item for item in items}


LOOKUPS: list[tuple[str, Callable[[], object], object]] = [
    ("getitem", lambda: PROVIDERS["example-a"].provider_id, "example-a"),
    ("iter", lambda: list(PROVIDERS), ["example-a"]),
    ("len", lambda: len(PROVIDERS), 1),
    ("contains", lambda: "example-a" in PROVIDERS, True),
    ("get", lambda: PROVIDERS.get("example-a") is not None, True),
    ("values", lambda: [item.provider_id for item in PROVIDERS.values()], ["example-a"]),
    ("registry", lambda: list(registry.registry()), ["example-a"]),
    ("provider", lambda: provider("example-a").provider_id, "example-a"),
    (
        "providers_for",
        lambda: providers_for(core.Capability.OBJECT_STORAGE),
        [("example-a", core.Evidence.DOCUMENTED)],
    ),
    ("assess", lambda: [item.provider_id for item in assess([])], ["example-a"]),
]


@pytest.mark.parametrize(
    ("lookup", "expected"),
    [(lookup, expected) for _, lookup, expected in LOOKUPS],
    ids=[name for name, _, _ in LOOKUPS],
)
def test_every_lookup_runs_the_pending_loaders_first(
    point: ExtensionPoint, lookup: Callable[[], object], expected: object
) -> None:
    calls: list[str] = []

    def loader() -> None:
        calls.append("loaded")
        install_providers(_by_id(_example("example-a")))

    point.add_loader(loader)
    assert calls == []
    assert lookup() == expected
    assert lookup() == expected
    assert calls == ["loaded"]


def test_a_loader_added_after_a_lookup_runs_before_the_next(point: ExtensionPoint) -> None:
    install_providers(_by_id(_example("example-a")))
    assert list(PROVIDERS) == ["example-a"]
    point.add_loader(lambda: install_providers(_by_id(_example("example-b"))))
    assert list(PROVIDERS) == ["example-a", "example-b"]


def test_providers_keep_the_order_of_their_first_registration(point: ExtensionPoint) -> None:
    point.add_loader(
        lambda: install_providers(_by_id(_example("example-c"), _example("example-a")))
    )
    point.add_loader(lambda: install_providers(_by_id(_example("example-b"))))
    assert list(PROVIDERS) == ["example-c", "example-a", "example-b"]
    install_providers(_by_id(_example("example-b"), _example("example-a")))
    assert list(PROVIDERS) == ["example-c", "example-a", "example-b"]
    assert [item.provider_id for item in assess([])] == ["example-c", "example-a", "example-b"]


def test_a_conflicting_registration_is_an_error_and_registers_nothing() -> None:
    first = _example("example-a")
    install_providers(_by_id(first, _example("example-b")))
    with pytest.raises(RegistryError) as error:
        install_providers(_by_id(_example("example-c"), _example("example-a", plan="Other")))
    assert str(error.value) == (
        "Provider 'example-a' is already registered with a different definition."
    )
    assert list(PROVIDERS) == ["example-a", "example-b"]
    assert PROVIDERS["example-a"] is first


def test_a_loader_s_conflict_fails_every_lookup(point: ExtensionPoint) -> None:
    """A loader that raised runs again before the next lookup, so the conflict stays visible."""
    install_providers(_by_id(_example("example-a")))
    point.add_loader(lambda: install_providers(_by_id(_example("example-a", plan="Other"))))
    for _ in range(2):
        with pytest.raises(RegistryError, match="'example-a' is already registered"):
            provider("example-a")
    with pytest.raises(RegistryError):
        list(PROVIDERS)


def test_registering_equal_providers_again_is_a_no_op() -> None:
    """A loader may run more than once; the first registered object stays."""
    first = _example("example-a")
    install_providers(_by_id(first))
    install_providers(_by_id(_example("example-a")))
    install_providers(_by_id(first))
    assert registry.registry() == {"example-a": first}
    assert PROVIDERS["example-a"] is first


def test_a_provider_must_be_registered_under_its_own_id() -> None:
    with pytest.raises(RegistryError) as error:
        install_providers({"example-b": _example("example-a")})
    assert str(error.value) == (
        "Provider 'example-a' cannot be registered under 'example-b': "
        "the key must be its provider ID."
    )
    assert len(PROVIDERS) == 0


def test_installing_copies_the_mapping() -> None:
    providers = _by_id(_example("example-a"))
    install_providers(providers)
    providers["example-b"] = _example("example-b")
    assert list(PROVIDERS) == ["example-a"]


def test_the_providers_view_is_read_only() -> None:
    install_providers(_by_id(_example("example-a")))
    assert isinstance(PROVIDERS, Mapping)
    assert not isinstance(PROVIDERS, MutableMapping)
    view = cast(Any, PROVIDERS)
    with pytest.raises(TypeError):
        view["example-b"] = _example("example-b")
    with pytest.raises(TypeError):
        del view["example-a"]
    for name in ("pop", "popitem", "clear", "update", "setdefault"):
        assert not hasattr(PROVIDERS, name), name
    with pytest.raises(AttributeError):
        view.extra = "value"
    snapshot = registry.registry()
    assert isinstance(snapshot, MappingProxyType)
    with pytest.raises(TypeError):
        cast(Any, snapshot)["example-b"] = _example("example-b")
    assert list(PROVIDERS) == ["example-a"]


def test_the_providers_view_is_live_and_a_snapshot_is_not() -> None:
    keys = PROVIDERS.keys()
    snapshot = registry.registry()
    install_providers(_by_id(_example("example-a")))
    assert list(keys) == ["example-a"]
    assert dict(PROVIDERS) == {"example-a": PROVIDERS["example-a"]}
    assert registry.registry() == PROVIDERS
    assert dict(snapshot) == {}
    install_providers(_by_id(_example("example-b")))
    assert list(keys) == ["example-a", "example-b"]


def test_the_view_names_the_registered_providers() -> None:
    assert repr(PROVIDERS) == "<registered providers: none>"
    install_providers(_by_id(_example("example-a"), _example("example-b")))
    assert repr(PROVIDERS) == "<registered providers: example-a, example-b>"


def test_an_empty_registry_offers_nothing() -> None:
    assert assess([]) == []
    assert providers_for(core.Capability.OBJECT_STORAGE) == []
    with pytest.raises(KeyError) as error:
        provider("example-a")
    assert error.value.args == ("Unknown provider 'example-a'; known: .",)
    measurement = core.Measurement("example-a", "storage", 1, "bytes", "example")
    with pytest.raises(KeyError, match="Unknown provider 'example-a' in measurements"):
        assess([measurement])


def test_concurrent_equal_registrations_register_each_provider_once() -> None:
    providers = _by_id(*(_example(f"example-{index:02}") for index in range(50)))
    threads = [threading.Thread(target=install_providers, args=(providers,)) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert list(PROVIDERS) == list(providers)
    assert all(PROVIDERS[name] is item for name, item in providers.items())
