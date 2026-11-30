"""Slowly Changing Dimension Type 2 merge as a pure DataFrame function (testable locally).

In Fabric the result is written with ``TableStore.write`` (small dims) or translated to a Delta
MERGE with the classic "staged union" pattern for very large dimensions.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

HIGH_DATE = "9999-12-31 00:00:00"


def _with_scd_cols(df: DataFrame, business_key: str, effective_ts) -> DataFrame:
    return (df.withColumn("valid_from", F.lit(effective_ts).cast("timestamp"))
              .withColumn("valid_to", F.lit(HIGH_DATE).cast("timestamp"))
              .withColumn("is_current", F.lit(True))
              .withColumn("sk", F.xxhash64(F.col(business_key), F.col("valid_from"))))


def scd2_merge(current: DataFrame | None, incoming: DataFrame, business_key: str,
               tracked: list[str], effective_ts: str) -> DataFrame:
    """Return the full dimension after applying ``incoming`` snapshot/changes at ``effective_ts``.

    * New key -> insert current row.
    * Tracked attribute changed -> close current row (valid_to = effective_ts) and insert new row.
    * Unchanged / absent keys -> untouched (absence is not deletion; deletes arrive as is_deleted).
    """
    incoming = incoming.withColumn(
        "_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in tracked]), 256))
    if current is None:
        return _with_scd_cols(incoming, business_key, effective_ts)

    history = current.filter(~F.col("is_current"))
    open_rows = current.filter(F.col("is_current"))

    cmp = open_rows.select(business_key, F.col("_hash").alias("_cur_hash")).join(
        incoming.select(business_key, "_hash"), on=business_key, how="full_outer")
    changed_keys = cmp.filter(F.col("_cur_hash").isNotNull() & F.col("_hash").isNotNull()
                              & (F.col("_cur_hash") != F.col("_hash"))).select(business_key)
    new_keys = cmp.filter(F.col("_cur_hash").isNull()).select(business_key)

    closed = (open_rows.join(changed_keys, business_key, "left_semi")
              .withColumn("valid_to", F.lit(effective_ts).cast("timestamp"))
              .withColumn("is_current", F.lit(False)))
    still_open = open_rows.join(changed_keys, business_key, "left_anti")
    inserts = _with_scd_cols(
        incoming.join(changed_keys.unionByName(new_keys), business_key, "left_semi"), business_key, effective_ts)

    return (history.unionByName(closed, allowMissingColumns=True)
                   .unionByName(still_open, allowMissingColumns=True)
                   .unionByName(inserts, allowMissingColumns=True))
