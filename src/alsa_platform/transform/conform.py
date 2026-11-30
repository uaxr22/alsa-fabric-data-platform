"""Silver conformance: promote attributes from bronze JSON, rename, type, decode option sets.

Everything is driven by ``config/sources/dataverse.yml`` so adding a Dataverse column is a config
change reviewed in a pull request, not a code change.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from alsa_platform.config import EntityConfig

TYPE_MAP = {"string": "string", "int": "int", "long": "bigint", "decimal": "decimal(18,2)",
            "double": "double", "boolean": "boolean", "timestamp": "timestamp", "date": "date"}


def _cast(col: Column, type_name: str) -> Column:
    if type_name == "timestamp":
        return F.to_timestamp(col)  # Dataverse emits ISO-8601 UTC ("2026-03-01T09:15:00Z")
    if type_name == "string":
        return F.nullif(F.trim(col), F.lit(""))
    return col.cast(TYPE_MAP[type_name])


def option_set_expr(column: str, mapping: dict[int, str]) -> Column:
    """Decode a Dataverse choice (option set) integer into its label; unknown codes are kept visible."""
    expr = None
    for code, label in sorted(mapping.items()):
        cond = F.col(column).cast("int") == F.lit(code)
        expr = F.when(cond, F.lit(label)) if expr is None else expr.when(cond, F.lit(label))
    fallback = F.when(F.col(column).isNull(), F.lit(None)).otherwise(
        F.concat(F.lit("UNKNOWN("), F.col(column).cast("string"), F.lit(")")))
    return expr.otherwise(fallback) if expr is not None else fallback


def conform_entity(bronze_df: DataFrame, entity: EntityConfig) -> DataFrame:
    """Bronze (payload JSON) -> typed, renamed silver columns + lineage metadata."""
    out = bronze_df
    for src in entity.select:
        out = out.withColumn(f"__raw_{src}", F.get_json_object("payload", f"$.{src}"))
    exprs: list[Column] = []
    for src in entity.select:
        target = entity.column_map.get(src, src)
        raw = F.col(f"__raw_{src}")
        typed = _cast(raw, entity.types.get(src, "string"))
        exprs.append(typed.alias(target))
        if src in entity.option_sets:
            exprs.append(option_set_expr(f"__raw_{src}", entity.option_sets[src]).alias(f"{target}_label"))
    meta = [F.col("_is_deleted"), F.col("versionnumber").alias("_source_version"),
            F.col("_ingested_at"), F.col("_run_id")]
    result = out.select(*exprs, *meta)
    business_cols = [entity.column_map.get(s, s) for s in entity.select]
    return result.withColumn("_row_hash", row_hash(business_cols))


def row_hash(columns: list[str]) -> Column:
    """Stable hash of business attributes, used for SCD2 change detection and recon."""
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in columns]), 256)
