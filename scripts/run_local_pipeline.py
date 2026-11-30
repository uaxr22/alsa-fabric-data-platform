"""Run the full ALSA platform end-to-end on a laptop / CI agent - no Fabric capacity needed.

    python scripts/run_local_pipeline.py --root ./.local_lakehouse

Day 1: initial load (full snapshot via change tracking) -> bronze -> silver (+DQ) -> gold -> recon
Day 2: incremental load (delta link) with renames, region moves, resolutions, a delete, new cases.
The real DataverseClient is used against an in-memory fake that speaks the Web API protocol.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
os.environ.setdefault("ALSA_FORCE_LOCAL", "1")

from alsa_platform.common.audit import RunContext  # noqa: E402
from alsa_platform.common.io import TableStore  # noqa: E402
from alsa_platform.common.spark import get_spark  # noqa: E402
from alsa_platform.config import load_entities, load_environment  # noqa: E402
from alsa_platform.ingestion.dataverse_client import DataverseClient, DataverseConfig  # noqa: E402
from alsa_platform.lineage.lineage import LineageEmitter  # noqa: E402
from alsa_platform.pipeline import (  # noqa: E402
    PlatformContext,
    build_gold,
    build_silver_entity,
    ingest_dataverse_entity,
    ingest_events,
    reconcile_silver_to_gold,
)
from alsa_platform.testing.sample_data import apply_batch_2, asset_events, build_source  # noqa: E402


def run_day(spark, root, dv, label, events=None, run_id=None) -> PlatformContext:
    env = load_environment("dev")
    store = TableStore(spark, root=root)
    ctx = PlatformContext(store, RunContext("pl_daily_load", run_id),
                          LineageEmitter(sink_dir=os.path.join(root, "_lineage")),
                          quarantine_threshold_pct=env["dq"]["quarantine_threshold_pct"])
    client = DataverseClient(DataverseConfig("https://alsa-dev.crm11.dynamics.com", page_size=100),
                             token_provider=lambda: "local-token", session=dv, sleep=lambda s: None)
    entities = load_entities()
    for name in ["account", "equipment", "incident"]:          # dependency order for referential DQ
        ingest_dataverse_entity(ctx, client, entities[name])
        build_silver_entity(ctx, entities[name])
    if events:
        ingest_events(ctx, events)
    build_gold(ctx, entities, datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    reconcile_silver_to_gold(ctx, source_active_case_count=len(dv.tables["incidents"]))
    store.write(ctx.run.to_dataframe(spark), "ops", "pipeline_run_log", mode="append")
    _report(ctx, label, store)
    return ctx


def _report(ctx: PlatformContext, label: str, store: TableStore) -> None:
    print(f"\n{'=' * 78}\n {label}   run_id={ctx.run.run_id}\n{'=' * 78}")
    for r in ctx.run.records:
        print(f"  {r.step:<28} {r.status:<10} read={r.rows_read:<5} written={r.rows_written:<6} "
              f"quarantined={r.rows_quarantined:<4} {r.duration_s}s")
    print("\n  Data quality (failed rules):")
    for table, dq in ctx.dq_results.items():
        fails = [f"{s['rule']}[{s['severity']}]={s['failed']}" for s in dq.summary if s["status"] == "FAIL"]
        print(f"    {table:<14} rows={dq.total_rows:<4} quarantined={dq.quarantined_rows:<3} "
              f"{', '.join(fails) or 'all rules passed'}")
    print("\n  Reconciliation:")
    for r in ctx.recon_results:
        print(f"    [{r.status}] {r.check}: source={r.source_count} target={r.target_count} "
              f"measures={json.dumps(r.measures)}")
    fact = store.read("gold", "fact_support_case")
    print("\n  SLA performance by priority (gold.fact_support_case):")
    spark = store.spark
    fact.createOrReplaceTempView("f")
    for row in spark.sql("""SELECT priority, COUNT(*) cases, ROUND(AVG(resolution_hours),1) avg_res_h,
                                   ROUND(100*AVG(CAST(sla_met AS INT)),1) sla_met_pct
                            FROM f WHERE resolved_on IS NOT NULL GROUP BY priority ORDER BY priority""").collect():
        print(f"    {row['priority']:<7} cases={row['cases']:<4} avg_resolution_h={row['avg_res_h']:<6} "
              f"sla_met={row['sla_met_pct']}%")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default=".local_lakehouse")
    ap.add_argument("--keep", action="store_true", help="do not wipe the local lakehouse first")
    args = ap.parse_args()
    root = os.path.abspath(args.root)
    if not args.keep and os.path.isdir(root):
        shutil.rmtree(root)
    spark = get_spark("alsa-local")
    dv = build_source()
    run_day(spark, root, dv, "DAY 1 - initial load", events=asset_events())
    changes = apply_batch_2(dv)
    ctx = run_day(spark, root, dv, "DAY 2 - incremental (delta link)", events=asset_events(seed=1067)[:50])

    dim = TableStore(spark, root=root).read("gold", "dim_unit")
    hist = dim.filter(dim.unit_id == changes["renamed_unit"]).orderBy("valid_from").collect()
    print("\n  SCD2 history for renamed unit:")
    for h in hist:
        print(f"    {h['unit_name']:<28} {h['valid_from']} -> {h['valid_to']} current={h['is_current']}")
    failed = [r for r in ctx.recon_results if r.status != "PASS"]
    print(f"\nLocal lakehouse written to {root}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
