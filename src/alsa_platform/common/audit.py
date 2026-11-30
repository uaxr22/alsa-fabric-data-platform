"""Run auditing: every pipeline step records what it did into ``lh_ops.pipeline_run_log``.

The log feeds the platform health report (failures, durations, row counts, DQ pass rates) and is the
first place to look when troubleshooting a production incident (see docs/07-runbook.md).
"""

from __future__ import annotations

import json
import logging
import time
import traceback
import uuid
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

log = logging.getLogger("alsa")
if not log.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    log.addHandler(handler)
    log.setLevel(logging.INFO)


@dataclass
class StepRecord:
    run_id: str
    pipeline: str
    step: str
    status: str = "RUNNING"
    started_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    ended_at: str | None = None
    duration_s: float | None = None
    rows_read: int = 0
    rows_written: int = 0
    rows_quarantined: int = 0
    error: str | None = None
    detail: str = "{}"


class RunContext:
    def __init__(self, pipeline: str, run_id: str | None = None):
        self.pipeline = pipeline
        self.run_id = run_id or uuid.uuid4().hex[:12]
        self.records: list[StepRecord] = []

    @contextmanager
    def step(self, name: str):
        rec = StepRecord(run_id=self.run_id, pipeline=self.pipeline, step=name)
        self.records.append(rec)
        t0 = time.perf_counter()
        log.info(json.dumps({"event": "step_start", "run_id": self.run_id, "step": name}))
        try:
            yield rec
            rec.status = "SUCCEEDED"
        except Exception as exc:
            rec.status = "FAILED"
            rec.error = f"{type(exc).__name__}: {exc}\n{traceback.format_exc(limit=3)}"
            raise
        finally:
            rec.ended_at = datetime.now(timezone.utc).isoformat()
            rec.duration_s = round(time.perf_counter() - t0, 3)
            log.info(json.dumps({"event": "step_end", "run_id": self.run_id, "step": name,
                                 "status": rec.status, "rows_written": rec.rows_written,
                                 "duration_s": rec.duration_s}))

    def as_rows(self) -> list[dict]:
        return [asdict(r) for r in self.records]

    def to_dataframe(self, spark):
        from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

        schema = StructType([
            StructField("run_id", StringType()), StructField("pipeline", StringType()),
            StructField("step", StringType()), StructField("status", StringType()),
            StructField("started_at", StringType()), StructField("ended_at", StringType()),
            StructField("duration_s", DoubleType()), StructField("rows_read", LongType()),
            StructField("rows_written", LongType()), StructField("rows_quarantined", LongType()),
            StructField("error", StringType()), StructField("detail", StringType()),
        ])
        return spark.createDataFrame(self.as_rows(), schema)
