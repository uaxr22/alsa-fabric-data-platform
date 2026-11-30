"""End-to-end: two daily runs through bronze -> silver -> gold with the real client against the fake API."""

import importlib.util
from pathlib import Path

import pytest

from alsa_platform.common.io import TableStore
from alsa_platform.testing.sample_data import apply_batch_2, asset_events, build_source

pytestmark = [pytest.mark.spark, pytest.mark.e2e]

_spec = importlib.util.spec_from_file_location(
    "run_local", Path(__file__).resolve().parents[1] / "scripts" / "run_local_pipeline.py")
run_local = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(run_local)


@pytest.fixture(scope="module")
def two_days(spark, tmp_path_factory):
    root = str(tmp_path_factory.mktemp("lakehouse"))
    dv = build_source(n_cases=120)
    day1 = run_local.run_day(spark, root, dv, "day1", events=asset_events(60))
    changes = apply_batch_2(dv)
    day2 = run_local.run_day(spark, root, dv, "day2", events=asset_events(60))   # full replay of events
    return TableStore(spark, root=root), dv, day1, day2, changes


def test_all_steps_succeed_and_reconcile(two_days):
    _, _, day1, day2, _ = two_days
    for ctx in (day1, day2):
        assert all(r.status == "SUCCEEDED" for r in ctx.run.records)
        assert all(r.status == "PASS" for r in ctx.recon_results)


def test_incremental_run_only_pulls_changes(two_days):
    _, _, _, day2, changes = two_days
    rec = {r.step: r for r in day2.run.records}
    expected = len(changes["resolved"]) + len(changes["new_cases"]) + 1
    assert rec["bronze.incident"].rows_read == expected
    assert rec["bronze.equipment"].rows_read == 0


def test_defective_records_are_quarantined_not_lost(two_days):
    store, *_ = two_days
    q = store.read("silver", "quarantine_support_case").collect()
    reasons = {e for r in q for e in r["_dq_errors"]}
    assert {"priority_valid", "cost_non_negative", "resolved_after_created"} <= reasons


def test_delete_is_soft_and_excluded_from_gold(two_days):
    store, _, _, _, changes = two_days
    silver = store.read("silver", "support_case").filter(f"case_id = '{changes['deleted_case']}'").collect()
    assert silver and silver[0]["_is_deleted"] is True
    assert store.read("gold", "fact_support_case").filter(f"case_id = '{changes['deleted_case']}'").count() == 0


def test_scd2_history_for_renamed_unit(two_days):
    store, _, _, _, changes = two_days
    hist = store.read("gold", "dim_unit").filter(f"unit_id = '{changes['renamed_unit']}'") \
                .orderBy("valid_from").collect()
    assert [h["unit_name"] for h in hist] == ["Severn Field Unit", "Severn & Avon Field Unit"]
    assert [h["is_current"] for h in hist] == [False, True]


def test_event_replay_is_idempotent(two_days):
    store, *_ = two_days
    ev = store.read("bronze", "asset_events")
    assert ev.count() == ev.select("event_id").distinct().count() == 60


def test_lineage_and_audit_written(two_days):
    store, _, _, day2, _ = two_days
    edges = day2.lineage.graph()
    assert ("lh_bronze/dv_incident", "silver_support_case", "lh_silver/support_case") in edges
    assert store.read("ops", "pipeline_run_log").select("run_id").distinct().count() == 2
    assert store.read("ops", "dq_results").count() > 0
