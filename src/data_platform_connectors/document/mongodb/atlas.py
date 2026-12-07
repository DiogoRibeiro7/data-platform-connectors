"""Atlas Administration API: verify the cluster tier and manage one temporary access entry.

Only three operations are used, with a service account that holds the project roles
"Project Read Only" and "Project Network Access Manager":

* read the cluster (tier, state, SRV host) so hosted writes run only on the expected Free
  cluster;
* summarise the project's IP access list (counts only; no addresses are reported);
* add one runner address with ``deleteAfterDate`` (Atlas removes it automatically) and
  remove it again when the job ends.

A ``0.0.0.0/0`` entry, a CIDR block or a private address is never added. Errors carry the
HTTP status and Atlas's fixed ``errorCode`` only; tokens and response bodies never appear.
"""

from __future__ import annotations

import base64
import ipaddress
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

from data_platform_connectors.document.mongodb.settings import AtlasApiSettings, MongoSettings

BASE_URL = "https://cloud.mongodb.com"
TOKEN_PATH = "/api/oauth/token"
CLUSTER_MEDIA = "application/vnd.atlas.2024-08-05+json"
ACCESS_MEDIA = "application/vnd.atlas.2025-03-12+json"
FREE_INSTANCE = "M0"
MAX_MINUTES = 360
COMMENT = "data-platform-lab CI runner (temporary)"
_ERROR_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,63}")

# (method, url, headers, body, timeout) -> (status, body bytes)
Transport = Callable[[str, str, Mapping[str, str], bytes | None, float], tuple[int, bytes]]


class AtlasApiError(RuntimeError):
    """A sanitised Administration API failure."""

    def __init__(self, operation: str, status: int | None, error_code: str | None = None) -> None:
        detail = "no response" if status is None else f"HTTP {status}"
        if error_code:
            detail += f", {error_code}"
        super().__init__(f"Atlas API {operation} failed ({detail}).")
        self.operation = operation
        self.status = status
        self.error_code = error_code


def urllib_transport(
    method: str, url: str, headers: Mapping[str, str], body: bytes | None, timeout: float
) -> tuple[int, bytes]:
    request = Request(url, data=body, headers=dict(headers), method=method)
    try:
        with urlopen(request, timeout=timeout) as response:
            return int(response.status), response.read()
    except HTTPError as error:
        return int(error.code), error.read()
    except (URLError, TimeoutError, OSError):
        return 0, b""


@dataclass(frozen=True, slots=True)
class ClusterTier:
    """Value-free facts about one cluster."""

    name: str
    instance_size: str | None
    provider: str | None
    backing_provider: str | None
    region: str | None
    state: str | None
    paused: bool | None
    mongodb_version: str | None
    srv_host: str | None = None

    @property
    def is_free(self) -> bool:
        return self.instance_size == FREE_INSTANCE

    def describe(self) -> dict[str, object]:
        return {
            "cluster": self.name,
            "instance_size": self.instance_size,
            "provider": self.provider,
            "backing_provider": self.backing_provider,
            "region": self.region,
            "state": self.state,
            "paused": self.paused,
            "mongodb_version": self.mongodb_version,
            "free_tier": self.is_free,
        }


def parse_cluster(payload: Mapping[str, Any]) -> ClusterTier:
    """Read the tier from a cluster description (API version 2024-08-05)."""
    region: Mapping[str, Any] = {}
    for spec in payload.get("replicationSpecs") or []:
        configs = spec.get("regionConfigs") or []
        if configs:
            region = configs[0]
            break
    electable = region.get("electableSpecs") or {}
    srv = (payload.get("connectionStrings") or {}).get("standardSrv")
    host = None
    if isinstance(srv, str) and srv.startswith("mongodb+srv://"):
        host = srv.removeprefix("mongodb+srv://").split("/", 1)[0].split("?", 1)[0].lower()
    paused = payload.get("paused")
    return ClusterTier(
        name=str(payload.get("name", "")),
        instance_size=electable.get("instanceSize") or region.get("instanceSize"),
        provider=region.get("providerName"),
        backing_provider=region.get("backingProviderName"),
        region=region.get("regionName"),
        state=payload.get("stateName"),
        paused=paused if isinstance(paused, bool) else None,
        mongodb_version=payload.get("mongoDBVersion"),
        srv_host=host,
    )


def runner_address(text: str) -> str:
    """One public IP address (no CIDR blocks, no private or reserved ranges)."""
    try:
        address = ipaddress.ip_address(text.strip())
    except ValueError:
        raise ValueError("The runner address must be a single IP address.") from None
    if not address.is_global:
        raise ValueError("The runner address must be a public address.")
    return str(address)


class AtlasApi:
    """A minimal Administration API client for one project and cluster."""

    def __init__(
        self,
        settings: AtlasApiSettings,
        *,
        transport: Transport = urllib_transport,
        timeout: float = 20.0,
        base_url: str = BASE_URL,
    ) -> None:
        self._settings = settings
        self._transport = transport
        self._timeout = timeout
        self._base = base_url
        self._token: str | None = None

    def _call(
        self,
        operation: str,
        method: str,
        path: str,
        *,
        media: str,
        body: object | None = None,
        accept_missing: bool = False,
    ) -> Any:
        headers = {"Authorization": f"Bearer {self._access_token()}", "Accept": media}
        data = None
        if body is not None:
            headers["Content-Type"] = media
            data = json.dumps(body).encode("utf-8")
        status, raw = self._transport(method, self._base + path, headers, data, self._timeout)
        if accept_missing and status == 404:
            return None
        if not 200 <= status < 300:
            raise AtlasApiError(operation, status or None, _error_code(raw))
        if not raw:
            return {}
        try:
            return json.loads(raw)
        except ValueError:
            raise AtlasApiError(operation, status, "UNREADABLE_RESPONSE") from None

    def _access_token(self) -> str:
        if self._token is None:
            pair = f"{self._settings.client_id.reveal()}:{self._settings.client_secret.reveal()}"
            headers = {
                "Authorization": "Basic " + base64.b64encode(pair.encode("utf-8")).decode(),
                "Accept": "application/json",
                "Content-Type": "application/x-www-form-urlencoded",
            }
            body = urlencode({"grant_type": "client_credentials"}).encode("ascii")
            status, raw = self._transport(
                "POST", self._base + TOKEN_PATH, headers, body, self._timeout
            )
            if status != 200:
                raise AtlasApiError("token", status or None, _error_code(raw))
            try:
                token = json.loads(raw)["access_token"]
            except (ValueError, KeyError, TypeError):
                raise AtlasApiError("token", status, "UNREADABLE_RESPONSE") from None
            if not isinstance(token, str) or not token:
                raise AtlasApiError("token", status, "UNREADABLE_RESPONSE")
            self._token = token
        return self._token

    @property
    def _group(self) -> str:
        return f"/api/atlas/v2/groups/{self._settings.project_id}"

    def cluster(self) -> ClusterTier:
        name = quote(self._settings.cluster, safe="")
        payload = self._call(
            "read cluster", "GET", f"{self._group}/clusters/{name}", media=CLUSTER_MEDIA
        )
        if not isinstance(payload, Mapping):
            raise AtlasApiError("read cluster", 200, "UNREADABLE_RESPONSE")
        return parse_cluster(payload)

    def access_summary(self) -> dict[str, object]:
        """Counts only: total entries, open-to-world entries and permanent entries."""
        payload = self._call(
            "read access list",
            "GET",
            f"{self._group}/accessList?itemsPerPage=500",
            media=ACCESS_MEDIA,
        )
        results = payload.get("results", []) if isinstance(payload, Mapping) else []
        world = sum(
            1
            for item in results
            if item.get("cidrBlock") in {"0.0.0.0/0", "::/0"}
            or item.get("ipAddress") in {"0.0.0.0", "::"}
        )
        permanent = sum(1 for item in results if not item.get("deleteAfterDate"))
        return {
            "entries": len(results),
            "open_to_world": world,
            "permanent_entries": permanent,
            "temporary_entries": len(results) - permanent,
        }

    def grant(self, address: str, minutes: int, *, now: datetime | None = None) -> str:
        """Allow one public address until ``now + minutes``; returns the expiry (UTC)."""
        if not 5 <= minutes <= MAX_MINUTES:
            raise ValueError(f"minutes must be from 5 to {MAX_MINUTES}.")
        address = runner_address(address)
        expires = ((now or datetime.now(UTC)) + timedelta(minutes=minutes)).replace(microsecond=0)
        entry = {
            "ipAddress": address,
            "comment": COMMENT,
            "deleteAfterDate": expires.isoformat().replace("+00:00", "Z"),
        }
        self._call(
            "add access entry",
            "POST",
            f"{self._group}/accessList",
            media=ACCESS_MEDIA,
            body=[entry],
        )
        return entry["deleteAfterDate"]

    def revoke(self, address: str) -> bool:
        """Remove the entry for one address; ``False`` if it had already gone."""
        address = runner_address(address)
        found = self._call(
            "remove access entry",
            "DELETE",
            f"{self._group}/accessList/{quote(address, safe='')}",
            media=ACCESS_MEDIA,
            accept_missing=True,
        )
        return found is not None


def _error_code(raw: bytes) -> str | None:
    try:
        code = json.loads(raw).get("errorCode")
    except (ValueError, AttributeError):
        return None
    return code if isinstance(code, str) and _ERROR_CODE.fullmatch(code) else None


class TierRejected(RuntimeError):
    """The cluster is not the expected Free cluster, so hosted writes are refused."""


def require_free_tier(tier: ClusterTier, settings: MongoSettings) -> dict[str, object]:
    """Refuse writes unless the API's cluster is the configured host and runs on M0."""
    if tier.srv_host is None or tier.srv_host != settings.host:
        raise TierRejected("The Atlas cluster does not match the configured host.")
    if not tier.is_free:
        raise TierRejected(
            f"The cluster tier is {tier.instance_size or 'unknown'}, not {FREE_INSTANCE}; "
            "hosted writes are refused."
        )
    if tier.paused:
        raise TierRejected("The cluster is paused.")
    return {**tier.describe(), "host_matches": True, "evidence": "atlas-admin-api"}
