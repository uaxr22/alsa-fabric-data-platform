"""Table storage abstraction.

In Fabric each medallion layer is its own lakehouse (``lh_bronze``, ``lh_silver``, ``lh_gold``) and
tables are Delta tables in OneLake. Locally (and in CI) we write Parquet under a root folder so the
identical transformation code can be unit tested without a Fabric capacity.
"""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

LAYER_LAKEHOUSE = {"bronze": "lh_bronze", "silver": "lh_silver", "gold": "lh_gold", "ops": "lh_ops"}


@dataclass
class TableStore:
    spark: SparkSession
    root: str | None = None  # local root folder; None => Fabric lakehouse tables
    use_delta: bool = False
    schema: str | None = "dbo"  # Fabric schema-enabled lakehouses: lakehouse.schema.table

    # ------------------------------------------------------------------ naming
    def _identifier(self, layer: str, name: str) -> str:
        lakehouse = LAYER_LAKEHOUSE[layer]
        return f"{lakehouse}.{self.schema}.{name}" if self.schema else f"{lakehouse}.{name}"

    def _path(self, layer: str, name: str) -> str:
        assert self.root, "local root not configured"
        return os.path.join(self.root, layer, name)

    # ------------------------------------------------------------------ io
    def exists(self, layer: str, name: str) -> bool:
        if self.root is None:
            return self.spark.catalog.tableExists(self._identifier(layer, name))
        return os.path.isdir(self._path(layer, name))

    def read(self, layer: str, name: str) -> DataFrame:
        if self.root is None:
            return self.spark.read.table(self._identifier(layer, name))
        return self.spark.read.parquet(self._path(layer, name))

    def write(self, df: DataFrame, layer: str, name: str, mode: str = "overwrite",
              partition_by: list[str] | None = None) -> int:
        """Write and return row count. Overwrites are safe even when ``df`` was read from the target."""
        if mode == "overwrite" and self.exists(layer, name):
            df = df.localCheckpoint(eager=True)  # break lineage to the files we are about to replace
        rows = df.count()
        if self.root is None:
            writer = df.write.format("delta").mode(mode).option("overwriteSchema", "true")
            if partition_by:
                writer = writer.partitionBy(*partition_by)
            writer.saveAsTable(self._identifier(layer, name))
        else:
            if mode == "overwrite" and self.exists(layer, name):
                shutil.rmtree(self._path(layer, name))
            writer = df.write.mode(mode)
            if partition_by:
                writer = writer.partitionBy(*partition_by)
            writer.parquet(self._path(layer, name))
        return rows

    def upsert(self, df: DataFrame, layer: str, name: str, keys: list[str]) -> int:
        """Idempotent MERGE on ``keys``. Uses Delta MERGE in Fabric, DataFrame merge locally."""
        if not self.exists(layer, name):
            return self.write(df, layer, name)
        if self.root is None:
            from delta.tables import DeltaTable

            target = DeltaTable.forName(self.spark, self._identifier(layer, name))
            cond = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
            (target.alias("t").merge(df.alias("s"), cond)
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
            return df.count()
        existing = self.read(layer, name)
        kept = existing.join(df.select(*keys).distinct(), on=keys, how="left_anti")
        merged = kept.unionByName(df, allowMissingColumns=True)
        self.write(merged, layer, name)
        return df.count()


def add_audit_columns(df: DataFrame, run_id: str, source: str) -> DataFrame:
    return (df.withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_run_id", F.lit(run_id))
              .withColumn("_source", F.lit(source)))
