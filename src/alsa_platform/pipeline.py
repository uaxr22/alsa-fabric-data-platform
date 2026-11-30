"""Reusable pipeline steps. Fabric notebooks are thin wrappers that call these functions, so the same
logic is unit-tested in CI, run locally against synthetic data, and executed in Fabric.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from pyspark.sql import functions as F

from alsa_platform.common.audit import RunContext, log
from alsa_platform.common.io import TableStore
from alsa_platform.config import EntityConfig, load_dq_rules
from alsa_platform.ingestion.bronze import WatermarkStore, records_to_bronze
from alsa_platform.ingestion.cdc import apply_changes, latest_per_key
from alsa_platform.ingestion.dataverse_client import DataverseClient
from alsa_platform.ingestion.events import parse_event_frame
from alsa_platform.lineage.lineage import LineageEmitter
from alsa_platform.quality.engine import DQResult, run_checks
from alsa_platform.quality.reconciliation import ReconResult, reconcile
from alsa_platform.transform import gold
from alsa_platform.transform.conform import conform_entity
from alsa_platform.transform.scd2 import scd2_merge


@dataclass
class PlatformContext:
    store: TableStore
    run: RunContext
    lineage: LineageEmitter = field(default_factory=LineageEmitter)
    quarantine_threshold_pct: float | None = None
    dq_results: dict[str, DQResult] = field(default_factory=dict)
    recon_results: list[ReconResult] = field(default_factory=list)

    @property
    def spark(self):
        return self.store.spark


# --------------------------------------------------------------------------- bronze
def ingest_dataverse_entity(ctx: PlatformContext, client: DataverseClient, entity: EntityConfig) -> int:
    """Incremental extract via change tracking -> append to lh_bronze.dv_<entity>; advance watermark
    only after the bronze write succeeds (at-least-once; silver is idempotent on key+version)."""
    wm = WatermarkStore(ctx.store)
    with ctx.run.step(f"bronze.{entity.name}") as rec:
        delta_link = wm.get(entity.name)
        result = client.extract_changes(entity.entity_set, entity.select, entity.keys[0], delta_link)
        rec.rows_read = len(result.records)
        rec.detail = json.dumps({"pages": result.pages, "deleted": result.deleted,
                                 "mode": "delta" if delta_link else "initial"})
        if result.records:
            df = records_to_bronze(ctx.spark, entity, result.records, ctx.run.run_id)
            rec.rows_written = ctx.store.write(df, "bronze", f"dv_{entity.name}", mode="append")
        wm.set(entity.name, result.delta_link, ctx.run.run_id)
    ctx.lineage.emit(f"bronze_{entity.name}", ctx.run.run_id, [f"dataverse/{entity.entity_set}"],
                     [f"lh_bronze/dv_{entity.name}"], facets={"rows": rec.rows_written})
    return rec.rows_written


def ingest_events(ctx: PlatformContext, raw_bodies: list[str]) -> int:
    """Batch equivalent of the streaming job (used for backfills and local runs)."""
    with ctx.run.step("bronze.asset_events") as rec:
        raw = ctx.spark.createDataFrame([(b,) for b in raw_bodies], "body string")
        good, dead = parse_event_frame(raw)
        good = good.dropDuplicates(["event_id"])
        if ctx.store.exists("bronze", "asset_events"):
            good = good.join(ctx.store.read("bronze", "asset_events").select("event_id"), "event_id", "left_anti")
        rec.rows_read = len(raw_bodies)
        rec.rows_written = ctx.store.write(good, "bronze", "asset_events", mode="append")
        rec.rows_quarantined = ctx.store.write(dead, "bronze", "asset_events_deadletter", mode="append")
    ctx.lineage.emit("bronze_asset_events", ctx.run.run_id, ["eventhub/eh-asset-movements"],
                     ["lh_bronze/asset_events", "lh_bronze/asset_events_deadletter"])
    return rec.rows_written


# --------------------------------------------------------------------------- silver
def build_silver_entity(ctx: PlatformContext, entity: EntityConfig) -> DQResult | None:
    store = ctx.store
    bronze_name = f"dv_{entity.name}"
    with ctx.run.step(f"silver.{entity.silver_table}") as rec:
        if not store.exists("bronze", bronze_name):
            log.info("No bronze data for %s", entity.name)
            return None
        batch = store.read("bronze", bronze_name).filter(F.col("_run_id") == ctx.run.run_id)
        conformed = conform_entity(batch, entity)
        key = entity.column_map.get(entity.keys[0], entity.keys[0])
        conformed = latest_per_key(conformed, [key], ["_source_version"])
        rec.rows_read = conformed.count()
        if rec.rows_read == 0:
            return None

        deletes = conformed.filter(F.col("_is_deleted"))
        upserts = conformed.filter(~F.col("_is_deleted"))
        refs = {}
        for rule in load_dq_rules(entity.silver_table):
            if rule["type"] == "referential" and store.exists("silver", rule["ref_table"]):
                refs[rule["ref_table"]] = store.read("silver", rule["ref_table"]).filter(~F.col("_is_deleted"))
        rules = [r for r in load_dq_rules(entity.silver_table)
                 if r["type"] != "referential" or r["ref_table"] in refs]
        dq = run_checks(upserts, entity.silver_table, rules, refs, ctx.quarantine_threshold_pct)
        ctx.dq_results[entity.silver_table] = dq

        current = store.read("silver", entity.silver_table) if store.exists("silver", entity.silver_table) else None
        changes = dq.valid.unionByName(deletes, allowMissingColumns=True)
        new_state = apply_changes(current, changes, [key], "_source_version", soft_delete=True)
        rec.rows_written = store.write(new_state, "silver", entity.silver_table)
        if dq.quarantined_rows:
            rec.rows_quarantined = store.write(dq.quarantine, "silver", f"quarantine_{entity.silver_table}",
                                               mode="append")
        store.write(dq.summary_df(ctx.spark, ctx.run.run_id), "ops", "dq_results", mode="append")
        rec.detail = json.dumps({"dq_failed_rules": [s["rule"] for s in dq.summary if s["status"] == "FAIL"]})
    ctx.lineage.emit(f"silver_{entity.silver_table}", ctx.run.run_id, [f"lh_bronze/{bronze_name}"],
                     [f"lh_silver/{entity.silver_table}", f"lh_silver/quarantine_{entity.silver_table}"],
                     facets={"quarantined": dq.quarantined_rows})
    return dq


# --------------------------------------------------------------------------- gold
def build_gold(ctx: PlatformContext, entities: dict[str, EntityConfig], as_of: str) -> None:
    s, spark = ctx.store, ctx.spark
    with ctx.run.step("gold.dim_date") as rec:
        if not s.exists("gold", "dim_date"):
            rec.rows_written = s.write(gold.build_dim_date(spark), "gold", "dim_date")

    with ctx.run.step("gold.dim_unit") as rec:
        tracked = entities["account"].scd2["tracked"]
        current = s.read("gold", "dim_unit").filter(F.col("sk") != gold.UNKNOWN_KEY) \
            if s.exists("gold", "dim_unit") else None
        dim = scd2_merge(current, gold.unit_scd_input(s.read("silver", "unit")), "unit_id", tracked, as_of)
        unknown = (spark.createDataFrame([(gold.UNKNOWN_KEY, "Unknown unit", "Unknown")],
                                         "sk long, unit_name string, region_label string")
                   .withColumn("valid_from", F.lit("1900-01-01").cast("timestamp"))
                   .withColumn("valid_to", F.lit("9999-12-31").cast("timestamp"))
                   .withColumn("is_current", F.lit(True)))
        rec.rows_written = s.write(dim.unionByName(unknown, allowMissingColumns=True), "gold", "dim_unit")

    with ctx.run.step("gold.dim_equipment") as rec:
        rec.rows_written = s.write(gold.build_dim_equipment(s.read("silver", "equipment"), as_of),
                                   "gold", "dim_equipment")

    with ctx.run.step("gold.fact_support_case") as rec:
        fact = gold.build_fact_support_case(s.read("silver", "support_case"), s.read("gold", "dim_unit"),
                                            s.read("gold", "dim_equipment"))
        rec.rows_written = s.write(fact, "gold", "fact_support_case")

    if s.exists("bronze", "asset_events"):
        with ctx.run.step("gold.fact_asset_movement") as rec:
            rec.rows_written = s.write(gold.build_fact_asset_movement(s.read("bronze", "asset_events"),
                                                                      s.read("gold", "dim_equipment")),
                                       "gold", "fact_asset_movement")

    with ctx.run.step("gold.dp_case_features") as rec:
        rec.rows_written = s.write(gold.build_case_features(s.read("gold", "fact_support_case"),
                                                            s.read("gold", "dim_unit"),
                                                            s.read("gold", "dim_equipment")),
                                   "gold", "dp_case_features")
    ctx.lineage.emit("gold_star_schema", ctx.run.run_id,
                     ["lh_silver/unit", "lh_silver/equipment", "lh_silver/support_case", "lh_bronze/asset_events"],
                     ["lh_gold/dim_unit", "lh_gold/dim_equipment", "lh_gold/fact_support_case",
                      "lh_gold/fact_asset_movement", "lh_gold/dp_case_features"])


# --------------------------------------------------------------------------- reconciliation
def reconcile_silver_to_gold(ctx: PlatformContext, source_active_case_count: int | None = None) -> list[ReconResult]:
    s = ctx.store
    with ctx.run.step("ops.reconciliation") as rec:
        silver_cases = s.read("silver", "support_case").filter(~F.col("_is_deleted"))
        fact = s.read("gold", "fact_support_case")
        results = [reconcile("silver.support_case -> gold.fact_support_case", silver_cases, fact,
                             ["case_id"], ["cost_gbp"])]
        if source_active_case_count is not None:
            quarantined = 0
            if s.exists("silver", "quarantine_support_case"):
                q = s.read("silver", "quarantine_support_case").select("case_id").distinct()
                quarantined = q.join(silver_cases.select("case_id"), "case_id", "left_anti").count()
            from alsa_platform.quality.reconciliation import ReconResult as RR

            t = silver_cases.count() + quarantined
            results.append(RR("dataverse.incidents -> silver (+quarantine)", source_active_case_count, t,
                              source_active_case_count - t,
                              status="PASS" if t == source_active_case_count else "FAIL"))
        ctx.recon_results.extend(results)
        rows = [r.as_row() | {"run_id": ctx.run.run_id} for r in results]
        df = ctx.spark.createDataFrame(
            [(r["check"], r["source_count"], r["target_count"], r["count_diff"], r["measures"],
              r["missing_in_target"], r["unexpected_in_target"], r["status"], r["run_id"]) for r in rows],
            "check string, source_count long, target_count long, count_diff long, measures string, "
            "missing_in_target string, unexpected_in_target string, status string, run_id string")
        rec.rows_written = s.write(df, "ops", "reconciliation_log", mode="append")
        rec.detail = json.dumps({r.check: r.status for r in results})
    return results
