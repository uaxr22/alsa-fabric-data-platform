"""Column-light lineage capture in OpenLineage format.

Fabric/Purview give item-level lineage (pipeline -> notebook -> lakehouse -> semantic model) out of
the box. We add dataset-level run events from code so that lineage survives notebooks, includes
row counts and DQ outcome, and can be exported to Microsoft Purview via its Atlas API.
"""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

PRODUCER = "https://dev.azure.com/alsa/data-platform/alsa_platform"  # fictitious
NAMESPACE = "onelake://ALSA-DataPlatform"


@dataclass
class LineageEmitter:
    job_namespace: str = "alsa.fabric"
    sink_dir: str | None = None
    events: list[dict] = field(default_factory=list)

    def emit(self, job: str, run_id: str, inputs: list[str], outputs: list[str],
             state: str = "COMPLETE", facets: dict | None = None) -> dict:
        event = {
            "eventType": state,
            "eventTime": datetime.now(timezone.utc).isoformat(),
            "producer": PRODUCER,
            "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent",
            "run": {"runId": str(uuid.uuid5(uuid.NAMESPACE_URL, run_id + job)),
                    "facets": {"alsa_run": {"run_id": run_id, **(facets or {})}}},
            "job": {"namespace": self.job_namespace, "name": job},
            "inputs": [{"namespace": NAMESPACE, "name": i} for i in inputs],
            "outputs": [{"namespace": NAMESPACE, "name": o} for o in outputs],
        }
        self.events.append(event)
        if self.sink_dir:
            os.makedirs(self.sink_dir, exist_ok=True)
            with open(os.path.join(self.sink_dir, f"{run_id}.jsonl"), "a", encoding="utf-8") as fh:
                fh.write(json.dumps(event) + "\n")
        return event

    def graph(self) -> list[tuple[str, str, str]]:
        """(input, job, output) edges - used to render docs/lineage.md and for tests."""
        return [(i["name"], e["job"]["name"], o["name"]) for e in self.events for i in e["inputs"] for o in e["outputs"]]
