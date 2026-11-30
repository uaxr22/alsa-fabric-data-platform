"""An in-memory stand-in for the Dataverse Web API that speaks the same change-tracking protocol
(paging via ``@odata.nextLink``, ``@odata.deltaLink`` + ``$deltatoken``, ``$deletedEntity`` tombstones,
429 throttling). Lets the *real* DataverseClient be exercised in unit tests and local runs.
"""

from __future__ import annotations

import copy
import json
from dataclasses import dataclass, field
from urllib.parse import parse_qs, urlparse

BASE = "https://alsa-dev.crm11.dynamics.com/api/data/v9.2"


@dataclass
class FakeResponse:
    status_code: int
    payload: dict = field(default_factory=dict)
    headers: dict = field(default_factory=dict)

    def json(self):
        return self.payload

    @property
    def text(self):
        return json.dumps(self.payload)


class FakeDataverse:
    def __init__(self, page_size: int = 100, throttle_first_n: int = 0):
        self.tables: dict[str, dict[str, dict]] = {}
        self.keys: dict[str, str] = {}
        self.deletes: dict[str, list[tuple[str, int]]] = {}
        self.version = 1000
        self.page_size = page_size
        self._throttle_remaining = throttle_first_n
        self.calls: list[str] = []

    # ------------------------------------------------------------ mutation API
    def register(self, entity_set: str, key: str) -> None:
        self.tables.setdefault(entity_set, {})
        self.deletes.setdefault(entity_set, [])
        self.keys[entity_set] = key

    def upsert(self, entity_set: str, record: dict) -> None:
        self.version += 1
        rec = copy.deepcopy(record)
        rec["versionnumber"] = self.version
        self.tables[entity_set][rec[self.keys[entity_set]]] = rec

    def delete(self, entity_set: str, record_id: str) -> None:
        self.version += 1
        self.tables[entity_set].pop(record_id, None)
        self.deletes[entity_set].append((record_id, self.version))

    # ------------------------------------------------------------ requests.Session duck-type
    def get(self, url: str, headers: dict | None = None, timeout: int | None = None) -> FakeResponse:
        self.calls.append(url)
        if self._throttle_remaining > 0:
            self._throttle_remaining -= 1
            return FakeResponse(429, {"error": {"code": "0x80072322", "message": "Rate limit"}},
                                {"Retry-After": "0"})
        parsed = urlparse(url)
        entity_set = parsed.path.rsplit("/", 1)[-1]
        if entity_set not in self.tables:
            return FakeResponse(404, {"error": {"message": f"Resource not found for the segment '{entity_set}'"}})
        q = parse_qs(parsed.query)
        select = q.get("$select", [""])[0]
        since = int(q["$deltatoken"][0]) if "$deltatoken" in q else None
        skip = int(q.get("$skiptoken", ["0"])[0])
        snap = int(q.get("snap", [str(self.version)])[0])

        rows = sorted(self.tables[entity_set].values(), key=lambda r: r["versionnumber"])
        rows = [r for r in rows if r["versionnumber"] <= snap and (since is None or r["versionnumber"] > since)]
        fields = [f for f in select.split(",") if f]
        out = [{k: v for k, v in r.items() if not fields or k in fields or k == "versionnumber"} for r in rows]
        if since is not None:
            ctx = f"{BASE}/$metadata#{entity_set}/$deletedEntity"
            out += [{"@odata.context": ctx, "id": rid, "reason": "deleted"}
                    for rid, v in self.deletes[entity_set] if since < v <= snap]
        page = out[skip: skip + self.page_size]
        body: dict = {"@odata.context": f"{BASE}/$metadata#{entity_set}", "value": page}
        base_q = f"{BASE}/{entity_set}?$select={select}"
        if skip + self.page_size < len(out):
            token = f"&$deltatoken={since}" if since is not None else ""
            body["@odata.nextLink"] = f"{base_q}{token}&snap={snap}&$skiptoken={skip + self.page_size}"
        else:
            body["@odata.deltaLink"] = f"{base_q}&$deltatoken={snap}"
        return FakeResponse(200, body)
