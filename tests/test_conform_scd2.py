import json

import pytest

from alsa_platform.config import load_entities
from alsa_platform.ingestion.bronze import records_to_bronze
from alsa_platform.transform.conform import conform_entity
from alsa_platform.transform.scd2 import scd2_merge

pytestmark = pytest.mark.spark


def test_conform_renames_types_and_decodes_option_sets(spark):
    entity = load_entities()["incident"]
    rec = {"incidentid": "c1", "ticketnumber": " CAS-10001-ABC123 ", "prioritycode": 1, "casetypecode": 7,
           "statecode": 1, "createdon": "2026-03-01T09:15:00Z", "alsa_resolvedon": "2026-03-01T12:15:00Z",
           "alsa_costgbp": "12.50", "alsa_slatargethours": 8, "versionnumber": 9}
    out = conform_entity(records_to_bronze(spark, entity, [rec], "r1"), entity).collect()[0]
    assert out["case_id"] == "c1"
    assert out["case_number"] == "CAS-10001-ABC123"          # trimmed
    assert out["priority_label"] == "High"
    assert out["case_type_label"] == "UNKNOWN(7)"            # unknown code stays visible
    assert out["status_label"] == "Resolved"
    assert float(out["cost_gbp"]) == 12.5
    assert out["resolved_on"].hour == 12
    assert out["_source_version"] == 9 and len(out["_row_hash"]) == 64


def test_bronze_keeps_full_payload_for_schema_drift(spark):
    entity = load_entities()["account"]
    rec = {"accountid": "a", "name": "X", "brand_new_column": 42, "versionnumber": 1}
    row = records_to_bronze(spark, entity, [rec], "r1").collect()[0]
    assert json.loads(row["payload"])["brand_new_column"] == 42


def test_scd2_insert_change_and_unchanged(spark):
    schema = "unit_id string, unit_name string, region string"
    v1 = spark.createDataFrame([("u1", "Alpha", "North"), ("u2", "Bravo", "South")], schema)
    d1 = scd2_merge(None, v1, "unit_id", ["unit_name", "region"], "2026-01-01 00:00:00")
    assert d1.filter("is_current").count() == 2

    v2 = spark.createDataFrame([("u1", "Alpha", "Wales"), ("u2", "Bravo", "South"),
                                ("u3", "Charlie", "North")], schema)
    d2 = scd2_merge(d1, v2, "unit_id", ["unit_name", "region"], "2026-02-01 00:00:00")
    rows = d2.orderBy("unit_id", "valid_from").collect()
    u1 = [r for r in rows if r["unit_id"] == "u1"]
    assert [r["region"] for r in u1] == ["North", "Wales"]
    assert u1[0]["is_current"] is False and str(u1[0]["valid_to"]) == "2026-02-01 00:00:00"
    assert len([r for r in rows if r["unit_id"] == "u2"]) == 1          # unchanged: no new version
    assert d2.select("sk").distinct().count() == d2.count()             # surrogate keys unique

    d3 = scd2_merge(d2, v2, "unit_id", ["unit_name", "region"], "2026-03-01 00:00:00")
    assert d3.count() == d2.count()                                      # idempotent re-run
