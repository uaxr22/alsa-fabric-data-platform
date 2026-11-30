from datetime import datetime, timedelta, timezone

import pytest

from alsa_platform.quality.engine import DataQualityBlockingError, run_checks
from alsa_platform.quality.reconciliation import reconcile, reconcile_count_only

pytestmark = pytest.mark.spark
SCHEMA = "case_id string, priority string, cost double, unit_id string, created timestamp, resolved timestamp"


@pytest.fixture
def cases(spark):
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        ("c1", "High", 10.0, "u1", now - timedelta(hours=5), now),
        ("c2", "Urgent", 10.0, "u1", now - timedelta(hours=5), None),       # bad option
        ("c3", "Low", -1.0, "u1", now - timedelta(hours=5), None),          # negative
        ("c4", "Low", 1.0, "ghost", now - timedelta(hours=5), None),        # orphan (warn)
        ("c4", "Low", 1.0, "u1", now - timedelta(hours=5), None),           # duplicate key
        (None, "Low", 1.0, "u1", now, now - timedelta(days=1)),             # null key + resolved<created
    ]
    return spark.createDataFrame(rows, SCHEMA)


RULES = [
    {"name": "id_nn", "type": "not_null", "column": "case_id", "severity": "error"},
    {"name": "id_unique", "type": "unique", "column": "case_id", "severity": "error"},
    {"name": "prio", "type": "accepted_values", "column": "priority", "values": ["High", "Normal", "Low"]},
    {"name": "cost", "type": "range", "column": "cost", "min": 0},
    {"name": "unit_ref", "type": "referential", "column": "unit_id", "ref_table": "unit",
     "ref_column": "unit_id", "severity": "warn"},
    {"name": "order", "type": "expression", "expr": "resolved IS NULL OR resolved >= created"},
    {"name": "fresh", "type": "freshness", "column": "created", "max_age_hours": 24, "severity": "warn"},
]


def test_rules_split_valid_and_quarantine(spark, cases):
    units = spark.createDataFrame([("u1",)], "unit_id string")
    res = run_checks(cases, "support_case", RULES, {"unit": units})
    s = {x["rule"]: x for x in res.summary}
    assert s["id_nn"]["failed"] == 1
    assert s["id_unique"]["failed"] == 2
    assert s["prio"]["failed"] == 1 and s["cost"]["failed"] == 1
    assert s["unit_ref"]["failed"] == 1 and s["unit_ref"]["severity"] == "warn"
    assert s["order"]["failed"] == 1
    assert s["fresh"]["status"] == "PASS"
    assert {r["case_id"] for r in res.valid.collect()} == {"c1"}
    assert res.quarantined_rows == 5
    q = {(r["case_id"], tuple(sorted(r["_dq_errors"]))) for r in res.quarantine.collect()}
    assert ("c2", ("prio",)) in q and (None, ("id_nn", "order")) in q


def test_warning_rows_are_published_with_flags(spark, cases):
    units = spark.createDataFrame([("u1",)], "unit_id string")
    rules = [r for r in RULES if r["name"] in ("unit_ref",)]
    res = run_checks(cases.filter("case_id = 'c4' AND unit_id = 'ghost'"), "t", rules, {"unit": units})
    row = res.valid.collect()[0]
    assert row["_dq_warnings"] == ["unit_ref"]


def test_quarantine_threshold_blocks_pipeline(cases):
    with pytest.raises(DataQualityBlockingError, match="threshold"):
        run_checks(cases, "t", [RULES[2]], quarantine_threshold_pct=5.0)


def test_blocking_dataset_rule(spark):
    empty = spark.createDataFrame([], "case_id string")
    with pytest.raises(DataQualityBlockingError, match="min_volume"):
        run_checks(empty, "t", [{"name": "min_volume", "type": "row_count_min", "min": 1, "block": True}])


def test_reconcile_pass_and_fail(spark):
    src = spark.createDataFrame([("a", 1.0), ("b", 2.0), ("c", 3.0)], "k string, amt double")
    assert reconcile("ok", src, src, ["k"], ["amt"]).status == "PASS"
    tgt = spark.createDataFrame([("a", 1.0), ("b", 2.5), ("z", 3.0)], "k string, amt double")
    r = reconcile("bad", src, tgt, ["k"], ["amt"])
    assert r.status == "FAIL"
    assert r.missing_in_target == ["c"] and r.unexpected_in_target == ["z"]
    assert r.measures["amt"]["diff"] == -0.5
    assert reconcile_count_only("cnt", 3, src).status == "PASS"
    assert reconcile_count_only("cnt", 4, src).status == "FAIL"
