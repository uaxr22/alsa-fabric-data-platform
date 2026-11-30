"""Bronze landing: raw, append-only, schema-on-read.

Every record is stored with its full JSON payload so upstream schema drift (a new Dataverse column,
a renamed option set) never breaks ingestion; silver decides which attributes are promoted.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType

from alsa_platform.common.io import TableStore
from alsa_platform.config import EntityConfig

BRONZE_SCHEMA = StructType([
    StructField("entity", StringType(), False),
    StructField("record_id", StringType(), True),
    StructField("versionnumber", LongType(), True),
    StructField("modifiedon", StringType(), True),
    StructField("_is_deleted", BooleanType(), False),
    StructField("payload", StringType(), False),
])


def records_to_bronze(spark: SparkSession, entity: EntityConfig, records: list[dict],
                      run_id: str) -> DataFrame:
    key = entity.keys[0]
    rows = []
    for r in records:
        version = r.get("versionnumber")
        rows.append((entity.name, r.get(key), int(version) if version is not None else None,
                     r.get("modifiedon"), bool(r.get("_is_deleted", False)),
                     json.dumps(r, sort_keys=True, default=str)))
    df = spark.createDataFrame(rows, BRONZE_SCHEMA)
    return (df.withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_run_id", F.lit(run_id))
              .withColumn("_source", F.lit(f"dataverse:{entity.entity_set}"))
              .withColumn("_load_date", F.current_date()))


class WatermarkStore:
    """Persists Dataverse delta links / high-water marks in ``lh_ops.watermark``."""

    def __init__(self, store: TableStore):
        self.store = store
        self.spark = store.spark

    def get(self, entity: str) -> str | None:
        if not self.store.exists("ops", "watermark"):
            return None
        rows = self.store.read("ops", "watermark").filter(F.col("entity") == entity).collect()
        return rows[0]["watermark"] if rows else None

    def set(self, entity: str, watermark: str | None, run_id: str) -> None:
        if watermark is None:
            return
        df = self.spark.createDataFrame(
            [(entity, watermark, run_id, datetime.now(timezone.utc).isoformat())],
            "entity string, watermark string, run_id string, updated_at string")
        self.store.upsert(df, "ops", "watermark", ["entity"])
