"""What every Google Cloud command shares: ADC, billing policy, adapters and failure output.

A command resolves only the settings its service needs, loads ADC under the credential
policy, reads the project's actual billing state (writes fail closed unless it is
``disabled``), and only then opens an adapter. Every Google touchpoint is injectable
(:class:`Hooks`) so tests run without credentials or the Google libraries.

Exit codes match the other provider CLIs: 0 success, 2 configuration, 3 Google Cloud API,
4 refused by policy or a failed acceptance gate.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any, NoReturn

from data_platform_core.config.errors import ConfigurationError
from data_platform_core.tables import PublicationError

from data_platform_connectors.cli.support import (
    EXIT_CONFIGURATION,
    EXIT_DATABASE,
    EXIT_REJECTED,
    Rejected,
)
from data_platform_connectors.google import bigquery, firestore
from data_platform_connectors.google.auth import (
    AdcCredentials,
    Loader,
    Transport,
    default_request,
    load_credentials,
    verify,
)
from data_platform_connectors.google.auth import session_transport as default_transport
from data_platform_connectors.google.errors import GcpError, GcpPolicyError
from data_platform_connectors.google.project import BillingState, enforce_billing, read_billing
from data_platform_connectors.google.settings import BigQuerySettings, FirestoreSettings, GcpProject


@dataclass(frozen=True, slots=True)
class Hooks:
    """Injectable Google touchpoints (defaults use the real libraries)."""

    loader: Loader | None = None
    request_factory: Callable[[], Any] = default_request
    transport_factory: Callable[[AdcCredentials], Transport] = default_transport
    bigquery_client: bigquery.ClientFactory = bigquery.default_client
    firestore_client: firestore.ClientFactory = firestore.default_client
    bigquery_module: Any = None
    firestore_module: Any = None


@dataclass
class Session:
    """One command's credentials, transport, billing state and adapters."""

    project: GcpProject
    hooks: Hooks
    adc: AdcCredentials = field(init=False)
    transport: Transport = field(init=False)
    _billing: BillingState | None = field(init=False, default=None)
    _adapters: list[bigquery.BigQueryAdapter | firestore.FirestoreAdapter] = field(
        init=False, default_factory=list
    )

    def __post_init__(self) -> None:
        self.adc = load_credentials(self.project, loader=self.hooks.loader)
        self.transport = self.hooks.transport_factory(self.adc)

    def verify(self) -> dict[str, object]:
        """Refresh the credential once; the report never holds the token."""
        return verify(self.adc, request_factory=self.hooks.request_factory)

    def billing(self, *, write: bool) -> tuple[BillingState, list[str]]:
        """Read billing once per command and apply the policy (raises if refused)."""
        if self._billing is None:
            self._billing = read_billing(self.transport, self.project.project_id)
        return self._billing, enforce_billing(self._billing, self.project, write=write)

    def bigquery(self, settings: BigQuerySettings) -> bigquery.BigQueryAdapter:
        adapter = bigquery.BigQueryAdapter(
            settings,
            adc=self.adc,
            client_factory=self.hooks.bigquery_client,
            module=self.hooks.bigquery_module,
        )
        self._adapters.append(adapter)
        return adapter

    def firestore(self, settings: FirestoreSettings) -> firestore.FirestoreAdapter:
        adapter = firestore.FirestoreAdapter(
            settings,
            adc=self.adc,
            client_factory=self.hooks.firestore_client,
            module=self.hooks.firestore_module,
            transport=self.transport,
        )
        self._adapters.append(adapter)
        return adapter

    def close(self) -> None:
        for adapter in self._adapters:
            with suppress(GcpError):  # Closing never masks the command's own outcome.
                adapter.close()
        self._adapters.clear()


def fail(code: int, payload: Mapping[str, object]) -> NoReturn:
    print(json.dumps({"status": "failed", **payload}, sort_keys=True, default=str))
    raise SystemExit(code)


def run(command: Callable[[], None], sessions: list[Session]) -> None:
    """Run a command body and map failures to sanitised JSON and exit codes."""
    try:
        command()
    except ConfigurationError as error:
        fail(EXIT_CONFIGURATION, error.describe())
    except GcpError as error:
        fail(EXIT_DATABASE, error.describe())
    except (GcpPolicyError, Rejected, PublicationError) as error:
        # A pinned source the catalogue refuses arrives as a PublicationError (SourceResolver).
        fail(EXIT_REJECTED, {"error": str(error)})
    except ValueError as error:
        # Argument validation (operators, limits, parameter types); messages are fixed text.
        fail(EXIT_CONFIGURATION, {"error": str(error)})
    finally:
        for session in sessions:
            session.close()
