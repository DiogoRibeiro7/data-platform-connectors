"""Cloudflare R2 specifics, kept out of the provider-independent storage logic.

R2 is S3-compatible. What differs, and is checked here only:

* endpoints are ``https://<account-id>[.<jurisdiction>].r2.cloudflarestorage.com`` and the
  signing region is ``auto``;
* S3 access key IDs are 32 lowercase hex characters and secret access keys 64 (the SHA-256
  of the API token value);
* bucket names are 3-63 lowercase letters, digits and hyphens.

Permission boundary: an R2 *Object Read* or *Object Read & Write* token is scoped to whole
buckets. There is no long-lived prefix scope, so a curated publisher token for a bucket can
also write every other prefix in that bucket. Prefix-scoped *temporary* credentials exist but
carry a session token, which the platform deliberately rejects.
"""

from __future__ import annotations

import re

PROVIDER = "cloudflare-r2"
REGION = "auto"
_ENDPOINT = re.compile(
    r"https://(?P<account>[0-9a-f]{32})(?:\.(?P<jurisdiction>eu|us))?"
    r"\.r2\.cloudflarestorage\.com/?"
)
_ACCOUNT_ID = re.compile(r"[0-9a-f]{32}")
_ACCESS_KEY_ID = re.compile(r"[0-9a-f]{32}")
_SECRET_ACCESS_KEY = re.compile(r"[0-9a-f]{64}")
_BUCKET = re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]")


def valid_account_id(value: str) -> bool:
    """Return whether ``value`` has the shape of a Cloudflare account ID."""
    return _ACCOUNT_ID.fullmatch(value) is not None


def valid_bucket(value: str) -> bool:
    """Return whether ``value`` is a valid R2 bucket name."""
    return _BUCKET.fullmatch(value) is not None


def valid_endpoint(value: str) -> bool:
    """Return whether ``value`` is an R2 S3 API endpoint (default or jurisdictional)."""
    return _ENDPOINT.fullmatch(value) is not None


def valid_access_key_id(value: str) -> bool:
    """Return whether ``value`` has the shape of an R2 S3 access key ID."""
    return _ACCESS_KEY_ID.fullmatch(value) is not None


def valid_secret_access_key(value: str) -> bool:
    """Return whether ``value`` has the shape of an R2 S3 secret access key."""
    return _SECRET_ACCESS_KEY.fullmatch(value) is not None


def endpoint_for(account_id: str, jurisdiction: str | None = None) -> str:
    """Derive the S3 API endpoint for an account (default jurisdiction unless given)."""
    if not valid_account_id(account_id):
        raise ValueError("Invalid Cloudflare account ID.")
    if jurisdiction not in (None, "eu", "us"):
        raise ValueError("Unsupported R2 jurisdiction.")
    middle = f".{jurisdiction}" if jurisdiction else ""
    return f"https://{account_id}{middle}.r2.cloudflarestorage.com"


def account_of(endpoint: str) -> str | None:
    """Return the account ID embedded in an R2 endpoint, or ``None`` if it is not one."""
    match = _ENDPOINT.fullmatch(endpoint)
    return match.group("account") if match else None


def masked_endpoint(endpoint: str) -> str:
    """Describe an endpoint without its account ID (for logs and reports)."""
    match = _ENDPOINT.fullmatch(endpoint)
    if match is None:
        return "<not an R2 endpoint>"
    jurisdiction = match.group("jurisdiction")
    middle = f".{jurisdiction}" if jurisdiction else ""
    return f"https://***{middle}.r2.cloudflarestorage.com"
