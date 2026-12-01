"""Dataverse Web API client with change tracking (incremental / CDC-style extraction).

Pattern (see docs/03-dataverse-integration.md):
  * High-volume tables -> "Link to Microsoft Fabric" (Dataverse shortcut into OneLake). No code here.
  * Low-volume / near-real-time tables, or tables not enabled for the link -> this client.

The client uses ``Prefer: odata.track-changes``. The first call returns a full snapshot plus an
``@odata.deltaLink``; we persist that link in ``lh_ops.watermark`` and replay it next run to receive
only inserts/updates and ``$deletedEntity`` tombstones since the previous run.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

import requests

log = logging.getLogger("alsa.dataverse")

RETRYABLE = {429, 500, 502, 503, 504}


@dataclass(frozen=True)
class DataverseConfig:
    environment_url: str  # e.g. https://alsa-prod.crm11.dynamics.com
    api_version: str = "9.2"
    page_size: int = 5000
    max_retries: int = 6
    timeout_s: int = 120

    @property
    def base(self) -> str:
        return f"{self.environment_url.rstrip('/')}/api/data/v{self.api_version}"


@dataclass
class ExtractResult:
    records: list[dict[str, Any]]
    delta_link: str | None
    pages: int
    deleted: int


class DataverseError(RuntimeError):
    pass


class DataverseClient:
    def __init__(self, config: DataverseConfig, token_provider: Callable[[], str],
                 session: requests.Session | None = None, sleep: Callable[[float], None] = time.sleep):
        self.config = config
        self._token_provider = token_provider
        self._session = session or requests.Session()
        self._sleep = sleep

    # ----------------------------------------------------------------- http
    def _headers(self, track_changes: bool) -> dict[str, str]:
        prefer = [f"odata.maxpagesize={self.config.page_size}",
                  'odata.include-annotations="OData.Community.Display.V1.FormattedValue"']
        if track_changes:
            prefer.append("odata.track-changes")
        return {
            "Authorization": f"Bearer {self._token_provider()}",
            "Accept": "application/json",
            "OData-MaxVersion": "4.0",
            "OData-Version": "4.0",
            "Prefer": ",".join(prefer),
        }

    def _get(self, url: str, track_changes: bool = True) -> dict[str, Any]:
        for attempt in range(1, self.config.max_retries + 1):
            resp = self._session.get(url, headers=self._headers(track_changes), timeout=self.config.timeout_s)
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code in RETRYABLE and attempt < self.config.max_retries:
                # Dataverse service-protection limits return 429 + Retry-After (seconds).
                wait = float(resp.headers.get("Retry-After", 2 ** attempt))
                log.warning("Dataverse %s on attempt %s; retrying in %.1fs", resp.status_code, attempt, wait)
                self._sleep(wait)
                continue
            raise DataverseError(f"GET {url} failed: {resp.status_code} {resp.text[:500]}")
        raise DataverseError(f"GET {url} exhausted retries")  # pragma: no cover

    # ----------------------------------------------------------------- api
    def initial_url(self, entity_set: str, select: list[str]) -> str:
        url = f"{self.config.base}/{entity_set}"
        return f"{url}?$select={','.join(select)}" if select else url

    def iter_pages(self, url: str) -> Iterator[dict[str, Any]]:
        while url:
            page = self._get(url)
            yield page
            url = page.get("@odata.nextLink")

    def extract_changes(self, entity_set: str, select: list[str], key: str,
                        delta_link: str | None = None) -> ExtractResult:
        """Return changed records since ``delta_link`` (or a full snapshot when None)."""
        url = delta_link or self.initial_url(entity_set, select)
        records: list[dict[str, Any]] = []
        new_delta, pages, deleted = None, 0, 0
        for page in self.iter_pages(url):
            pages += 1
            for row in page.get("value", []):
                if "$deletedEntity" in row.get("@odata.context", "") or row.get("reason") == "deleted":
                    deleted += 1
                    records.append({key: row.get("id"), "_is_deleted": True})
                else:
                    clean = {k: v for k, v in row.items() if not k.startswith("@odata.etag")}
                    clean["_is_deleted"] = False
                    records.append(clean)
            new_delta = page.get("@odata.deltaLink", new_delta)
        log.info("Extracted %s rows (%s deletes) from %s over %s page(s)", len(records), deleted, entity_set, pages)
        return ExtractResult(records=records, delta_link=new_delta, pages=pages, deleted=deleted)

    def write(self, method: str, path: str, body: dict | None = None, ok=(200, 201, 204),
              extra_headers: dict[str, str] | None = None) -> dict[str, Any]:
        """POST/PATCH/PUT for seeding and metadata (used by ingestion.dataverse_seed, not by pipelines)."""
        url = path if path.startswith("http") else f"{self.config.base}/{path.lstrip('/')}"
        headers = self._headers(track_changes=False) | {"Content-Type": "application/json",
                                                        "Prefer": "return=representation"} | (extra_headers or {})
        for attempt in range(1, self.config.max_retries + 1):
            resp = self._session.request(method, url, json=body, headers=headers, timeout=self.config.timeout_s)
            if resp.status_code in ok:
                return resp.json() if resp.content else {}
            if resp.status_code in RETRYABLE and attempt < self.config.max_retries:
                self._sleep(float(resp.headers.get("Retry-After", 2 ** attempt)))
                continue
            raise DataverseError(f"{method} {url} failed: {resp.status_code} {resp.text[:800]}")
        raise DataverseError(f"{method} {url} exhausted retries")  # pragma: no cover

    def get_json(self, path: str) -> dict[str, Any]:
        url = path if path.startswith("http") else f"{self.config.base}/{path.lstrip('/')}"
        return self._get(url, track_changes=False)

    def count(self, entity_set: str) -> int:
        """Source-side record count used for reconciliation (RetrieveTotalRecordCount is cached;
        $count is exact up to 5000, so we page for an exact answer on small/medium tables)."""
        total = 0
        url = f"{self.config.base}/{entity_set}?$select={entity_set[:-1]}id"
        for page in self.iter_pages(url):
            total += len(page.get("value", []))
        return total


def msal_token_provider(tenant_id: str, client_id: str, client_secret: str, environment_url: str):
    """Client-credentials token provider (service principal registered as a Dataverse application user).

    In Fabric the secret is fetched from Key Vault at runtime:
        secret = notebookutils.credentials.getSecret(kv_uri, "dataverse-spn-secret")
    """
    import msal  # optional dependency: pip install alsa-platform[auth]

    app = msal.ConfidentialClientApplication(
        client_id, authority=f"https://login.microsoftonline.com/{tenant_id}", client_credential=client_secret)
    scope = [f"{environment_url.rstrip('/')}/.default"]

    def _provider() -> str:
        result = app.acquire_token_for_client(scopes=scope)  # MSAL caches until expiry
        if "access_token" not in result:
            raise DataverseError(f"Token acquisition failed: {result.get('error_description')}")
        return result["access_token"]

    return _provider
