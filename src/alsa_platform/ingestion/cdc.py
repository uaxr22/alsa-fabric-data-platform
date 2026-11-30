"""Change-data-capture helpers shared by every incremental source.

Works for three change feeds we receive:
  * Dataverse Web API change tracking (``_is_deleted`` tombstones, ``versionnumber`` ordering)
  * Dataverse Link to Fabric / Synapse Link (``IsDelete`` flag, ``SinkModifiedOn``)
  * Azure SQL CDC extracts from the legacy finance system (``__$operation`` 1=delete)
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def normalise_delete_flag(df: DataFrame) -> DataFrame:
    """Map the different source-specific delete markers onto a single boolean ``_is_deleted``."""
    cols = set(df.columns)
    if "_is_deleted" in cols:
        expr = F.coalesce(F.col("_is_deleted").cast("boolean"), F.lit(False))
    elif "IsDelete" in cols:
        expr = F.coalesce(F.col("IsDelete").cast("boolean"), F.lit(False))
    elif "__$operation" in cols:
        expr = F.col("__$operation") == F.lit(1)
    else:
        expr = F.lit(False)
    return df.withColumn("_is_deleted", expr)


def latest_per_key(df: DataFrame, keys: list[str], order_cols: list[str]) -> DataFrame:
    """Keep the most recent change per business key (dedupes replays and multi-update batches)."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def apply_changes(current: DataFrame | None, changes: DataFrame, keys: list[str], order_col: str,
                  soft_delete: bool = True) -> DataFrame:
    """Apply a change batch to the current-state table and return the new current state.

    * Out-of-order safe: an incoming change only wins if its ``order_col`` >= the stored one.
    * Deletes become ``_is_deleted = true`` rows (soft delete, keeps audit trail) or are removed.
    """
    changes = latest_per_key(normalise_delete_flag(changes), keys, [order_col])
    if current is None:
        result = changes
    else:
        current = normalise_delete_flag(current)
        both = current.unionByName(changes, allowMissingColumns=True)
        # Web API tombstones carry no order column; a tombstone always beats any stored version.
        both = both.withColumn("_tomb", F.col("_is_deleted") & F.col(order_col).isNull())
        w = Window.partitionBy(*keys).orderBy(F.col("_tomb").desc(), F.col(order_col).desc_nulls_last())
        result = both.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn", "_tomb")
        # Carry forward last known attributes onto soft-deleted rows for audit/reporting.
        attrs = [c for c in current.columns if c not in keys and c != "_is_deleted"]
        if attrs:
            prev = current.select(*keys, *[F.col(c).alias(f"__prev_{c}") for c in attrs])
            result = result.join(prev, on=keys, how="left")
            for c in attrs:
                result = result.withColumn(
                    c, F.when(F.col("_is_deleted") & F.col(c).isNull(), F.col(f"__prev_{c}")).otherwise(F.col(c)))
            result = result.drop(*[f"__prev_{c}" for c in attrs])
    if not soft_delete:
        result = result.filter(~F.col("_is_deleted"))
    return result
