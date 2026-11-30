import json
from datetime import datetime

import pytest

from alsa_platform.ingestion.events import parse_event_frame, validate_event
from alsa_platform.transform import gold

GOOD = {"specversion": "1.0", "id": "e1", "source": "/depots/brecon/scanner-01",
        "type": "uk.gov.alsa.asset.moved", "time": "2026-06-01T10:00:00Z",
        "data": {"asset_tag": "AT-400001", "from_depot": "Brecon", "to_depot": "Bicester",
                 "moved_at": "2026-06-01T10:00:00Z", "distance_km": 210.5}}


def test_validate_event():
    assert validate_event(json.dumps(GOOD)).valid
    bad = validate_event({**GOOD, "type": "uk.gov.alsa.asset.moved", "data": {"asset_tag": "AT-1"}})
    assert not bad.valid and "missing data fields" in bad.errors[0]
    assert not validate_event("{{{").valid
    assert not validate_event({**GOOD, "type": "something.else"}).valid
    assert not validate_event({**GOOD, "time": "yesterday"}).valid


@pytest.mark.spark
def test_parse_event_frame_routes_bad_events_to_dead_letter(spark):
    raw = spark.createDataFrame([(json.dumps(GOOD),), ("nope",), ('{"id":"x"}',)], "body string")
    good, dead = parse_event_frame(raw)
    g = good.collect()
    assert len(g) == 1 and g[0]["to_depot"] == "Bicester" and g[0]["distance_km"] == 210.5
    assert dead.count() == 2


@pytest.mark.spark
def test_dim_date_financial_year(spark):
    d = {r["date"].isoformat(): r for r in gold.build_dim_date(spark, "2026-03-31", "2026-04-01").collect()}
    assert d["2026-03-31"]["financial_year"] == "FY2025/26" and d["2026-03-31"]["financial_quarter"] == 4
    assert d["2026-04-01"]["financial_year"] == "FY2026/27" and d["2026-04-01"]["financial_quarter"] == 1
    assert d["2026-04-01"]["date_key"] == 20260401


@pytest.mark.spark
def test_fact_point_in_time_unit_and_sla(spark):
    dim_unit = spark.createDataFrame([
        (1, "u1", datetime(2026, 1, 1), datetime(2026, 2, 1)),
        (2, "u1", datetime(2026, 2, 1), datetime(9999, 12, 31)),
    ], "sk long, unit_id string, valid_from timestamp, valid_to timestamp")
    dim_eq = spark.createDataFrame([(10, "e1")], "equipment_key long, equipment_id string")
    cases = spark.createDataFrame([
        ("c1", "CAS-1", "u1", "e1", "High", "Fault", "Resolved", datetime(2025, 12, 1), datetime(2025, 12, 1, 6), 8, 5.0, False),
        ("c2", "CAS-2", "u1", "e9", "High", "Fault", "Resolved", datetime(2026, 2, 10), datetime(2026, 2, 10, 12), 8, 5.0, False),
        ("c3", "CAS-3", "uX", "e1", "Low", "Fault", "Active", datetime(2026, 2, 10), None, 120, 0.0, False),
        ("c4", "CAS-4", "u1", "e1", "Low", "Fault", "Active", datetime(2026, 2, 10), None, 120, 0.0, True),
    ], "case_id string, case_number string, unit_id string, equipment_id string, priority_label string, "
       "case_type_label string, status_label string, created_on timestamp, resolved_on timestamp, "
       "sla_target_hours int, cost_gbp double, _is_deleted boolean")
    f = {r["case_id"]: r for r in gold.build_fact_support_case(cases, dim_unit, dim_eq).collect()}
    assert set(f) == {"c1", "c2", "c3"}                         # soft-deleted case excluded
    assert f["c1"]["unit_sk"] == 1                              # back-dated first version
    assert f["c2"]["unit_sk"] == 2                              # version valid at creation
    assert f["c3"]["unit_sk"] == gold.UNKNOWN_KEY
    assert f["c2"]["equipment_key"] == gold.UNKNOWN_KEY
    assert f["c1"]["sla_met"] is True and f["c2"]["sla_met"] is False and f["c3"]["sla_met"] is None
    assert f["c2"]["resolution_hours"] == 12.0
