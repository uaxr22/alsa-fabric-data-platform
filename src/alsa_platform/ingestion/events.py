"""Event-driven ingestion: depot asset-movement events (CloudEvents 1.0 over Azure Event Hubs).

Flow: depot scanners -> Azure Event Hubs (``eh-asset-movements``) -> Fabric Eventstream ->
      (a) Eventhouse/KQL for real-time ops dashboards, (b) ``lh_bronze.asset_events`` via the
      Spark Structured Streaming job below for the analytical model.

Dataverse business events (e.g. Case resolved) are published the same way through a Dataverse
service endpoint registered against Event Hubs, so both feeds share this envelope validation.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

REQUIRED_ENVELOPE = ("specversion", "id", "source", "type", "time", "data")
ALLOWED_TYPES = {"uk.gov.alsa.asset.moved", "uk.gov.alsa.asset.inspected", "uk.gov.alsa.case.resolved"}
REQUIRED_DATA = {"uk.gov.alsa.asset.moved": ("asset_tag", "from_depot", "to_depot", "moved_at"),
                 "uk.gov.alsa.asset.inspected": ("asset_tag", "depot", "condition", "inspected_at"),
                 "uk.gov.alsa.case.resolved": ("incidentid", "resolved_at")}

ASSET_EVENT_SCHEMA = StructType([
    StructField("specversion", StringType()), StructField("id", StringType()),
    StructField("source", StringType()), StructField("type", StringType()),
    StructField("time", StringType()),
    StructField("data", StructType([
        StructField("asset_tag", StringType()), StructField("from_depot", StringType()),
        StructField("to_depot", StringType()), StructField("depot", StringType()),
        StructField("condition", StringType()), StructField("moved_at", StringType()),
        StructField("inspected_at", StringType()), StructField("distance_km", DoubleType()),
    ])),
])


@dataclass
class ValidationOutcome:
    valid: bool
    event: dict[str, Any] | None
    errors: list[str]


def validate_event(raw: str | bytes | dict) -> ValidationOutcome:
    """Validate a CloudEvents envelope + type-specific payload. Invalid events go to the dead-letter table."""
    errors: list[str] = []
    try:
        event = raw if isinstance(raw, dict) else json.loads(raw)
    except (ValueError, TypeError) as exc:
        return ValidationOutcome(False, None, [f"unparseable: {exc}"])
    missing = [f for f in REQUIRED_ENVELOPE if f not in event]
    if missing:
        errors.append(f"missing envelope fields: {missing}")
    if event.get("specversion") not in (None, "1.0"):
        errors.append(f"unsupported specversion {event.get('specversion')}")
    etype = event.get("type")
    if etype and etype not in ALLOWED_TYPES:
        errors.append(f"unknown event type {etype}")
    data = event.get("data") or {}
    if etype in REQUIRED_DATA:
        dmissing = [f for f in REQUIRED_DATA[etype] if data.get(f) in (None, "")]
        if dmissing:
            errors.append(f"missing data fields: {dmissing}")
    if "time" in event:
        try:
            datetime.fromisoformat(str(event["time"]).replace("Z", "+00:00"))
        except ValueError:
            errors.append("time is not ISO-8601")
    return ValidationOutcome(not errors, event, errors)


def parse_event_frame(raw_df: DataFrame, body_col: str = "body") -> tuple[DataFrame, DataFrame]:
    """Split a frame of raw event bodies into (parsed, dead_letter). Works for batch and streaming."""
    parsed = raw_df.withColumn("_body", F.col(body_col).cast("string")) \
                   .withColumn("evt", F.from_json("_body", ASSET_EVENT_SCHEMA))
    ok = (F.col("evt.id").isNotNull() & F.col("evt.type").isin(*ALLOWED_TYPES)
          & F.col("evt.time").isNotNull() & F.col("evt.data.asset_tag").isNotNull())
    good = parsed.filter(ok).select(
        F.col("evt.id").alias("event_id"), F.col("evt.type").alias("event_type"),
        F.col("evt.source").alias("event_source"),
        F.to_timestamp("evt.time").alias("event_time"),
        F.col("evt.data.asset_tag").alias("asset_tag"),
        F.col("evt.data.from_depot").alias("from_depot"),
        F.coalesce("evt.data.to_depot", "evt.data.depot").alias("to_depot"),
        F.col("evt.data.condition").alias("condition"),
        F.col("evt.data.distance_km").alias("distance_km"),
    )
    dead = parsed.filter(~ok | F.col("evt").isNull()).select(
        F.col("_body").alias("raw_body"), F.current_timestamp().alias("dead_lettered_at"),
        F.lit("schema_validation_failed").alias("reason"))
    return good, dead


def start_asset_event_stream(spark, eventhub_conf: dict[str, str], checkpoint: str):  # pragma: no cover
    """Structured Streaming job used in Fabric (Spark Job Definition ``sjd_asset_events``).

    Exactly-once into Delta via checkpointing; idempotent on ``event_id`` downstream.
    """
    raw = spark.readStream.format("eventhubs").options(**eventhub_conf).load()

    def _write_batch(batch_df, batch_id):
        good, dead = parse_event_frame(batch_df)
        good.dropDuplicates(["event_id"]).write.format("delta").mode("append").saveAsTable("lh_bronze.asset_events")
        dead.write.format("delta").mode("append").saveAsTable("lh_bronze.asset_events_deadletter")

    return (raw.writeStream.foreachBatch(_write_batch)
            .option("checkpointLocation", checkpoint).trigger(processingTime="1 minute").start())
