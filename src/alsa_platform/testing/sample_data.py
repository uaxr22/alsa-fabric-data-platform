"""Deterministic synthetic Dataverse + event data for ALSA (fictitious).

Batch 1 seeds units, equipment and cases - including deliberately defective records so the
data-quality and quarantine paths are exercised. ``apply_batch_2`` mutates the source the way a
normal working day would: renames/re-regions units (SCD2), resolves cases, deletes one, adds new ones.
"""

from __future__ import annotations

import json
import random
import uuid
from datetime import datetime, timedelta, timezone

from alsa_platform.testing.fake_dataverse import FakeDataverse

NS = uuid.UUID("6f1c8a52-1d2b-4c1e-9a77-2b4f0d8e1a11")
DEPOTS = ["Catterick", "Donnington", "Bicester", "Ashchurch", "Kinloss", "Brecon", "Aldergrove", "Tidworth"]
UNIT_NAMES = ["Northern Supply Depot", "Midlands Regional Hub", "Severn Field Unit", "Wessex Support Unit",
              "Highland Logistics Unit", "Cambrian Field Unit", "Ulster Support Unit", "Thames Regional Hub",
              "Pennine Field Unit", "Fenland Depot", "Solent Field Unit", "ALSA Headquarters"]
EQUIPMENT = {1: ["Utility Truck", "Recovery Vehicle", "Tracked Carrier"], 2: ["Field Radio Set", "Sat Terminal"],
             3: ["10kVA Generator", "60kVA Generator"], 4: ["Field Medical Kit", "Defibrillator Unit"],
             5: ["Modular Shelter", "Rapid Tent"], 6: ["Workshop Toolkit", "Hydraulic Lift"]}
TITLES = ["Engine fault on start-up", "Intermittent comms failure", "Scheduled inspection overdue",
          "Hydraulic leak reported", "Request for replacement part", "Battery not holding charge",
          "Calibration query", "Damage reported after exercise"]


def gid(*parts) -> str:
    return str(uuid.uuid5(NS, "/".join(map(str, parts))))


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_source(now: datetime | None = None, page_size: int = 100, n_cases: int = 300,
                 seed: int = 1805) -> FakeDataverse:
    rnd = random.Random(seed)
    now = now or datetime.now(timezone.utc).replace(microsecond=0)
    dv = FakeDataverse(page_size=page_size)
    dv.register("accounts", "accountid")
    dv.register("alsa_equipments", "alsa_equipmentid")
    dv.register("incidents", "incidentid")

    hq = gid("unit", 11)
    for i, name in enumerate(UNIT_NAMES):
        dv.upsert("accounts", {
            "accountid": gid("unit", i), "name": name, "accountnumber": f"ALSA-U-{1001 + i}",
            "alsa_region": (i % 7) + 1, "alsa_unittype": 400 if i == 11 else [100, 200, 300][i % 3],
            "_parentaccountid_value": None if i == 11 else hq, "statecode": 0,
            "createdon": iso(now - timedelta(days=900)), "modifiedon": iso(now - timedelta(hours=2))})

    for j in range(40):
        cat = (j % 6) + 1
        dv.upsert("alsa_equipments", {
            "alsa_equipmentid": gid("eq", j), "alsa_assettag": f"AT-{400000 + j:06d}",
            "alsa_name": rnd.choice(EQUIPMENT[cat]), "alsa_category": cat,
            "alsa_homedepot": DEPOTS[j % len(DEPOTS)],
            "alsa_commissioneddate": (now - timedelta(days=rnd.randint(200, 4000))).date().isoformat(),
            "alsa_replacementvaluegbp": round(rnd.uniform(2_000, 450_000), 2), "statecode": 0,
            "modifiedon": iso(now - timedelta(hours=3))})
    # defect: duplicate asset tag + malformed tag
    dv.upsert("alsa_equipments", {"alsa_equipmentid": gid("eq", "dup"), "alsa_assettag": "AT-400001",
                                  "alsa_name": "Duplicate record", "alsa_category": 6, "alsa_homedepot": "Bicester",
                                  "alsa_commissioneddate": "2021-05-01", "alsa_replacementvaluegbp": 100.0,
                                  "statecode": 0, "modifiedon": iso(now)})
    dv.upsert("alsa_equipments", {"alsa_equipmentid": gid("eq", "bad"), "alsa_assettag": "T-12",
                                  "alsa_name": "Legacy import", "alsa_category": 2, "alsa_homedepot": "Brecon",
                                  "alsa_commissioneddate": "2019-01-01", "alsa_replacementvaluegbp": 900.0,
                                  "statecode": 0, "modifiedon": iso(now)})

    for k in range(n_cases):
        created = now - timedelta(days=rnd.randint(1, 180), hours=rnd.randint(0, 23))
        prio = rnd.choice([1, 2, 2, 3])
        sla = {1: 8, 2: 48, 3: 120}[prio]
        resolved = created + timedelta(hours=round(rnd.expovariate(1 / (sla * 0.8)), 1)) \
            if rnd.random() < 0.8 and created + timedelta(hours=sla * 3) < now else None
        dv.upsert("incidents", {
            "incidentid": gid("case", k),
            "ticketnumber": f"CAS-{10000 + k:05d}-{uuid.uuid5(NS, str(k)).hex[:6].upper()}",
            "title": rnd.choice(TITLES), "_customerid_value": gid("unit", rnd.randint(0, 10)),
            "_alsa_equipmentid_value": gid("eq", rnd.randint(0, 39)), "prioritycode": prio,
            "casetypecode": rnd.choice([1, 2, 2, 3]), "statecode": 1 if resolved else 0,
            "createdon": iso(created), "modifiedon": iso(resolved or created),
            "alsa_resolvedon": iso(resolved) if resolved else None, "alsa_slatargethours": sla,
            "alsa_costgbp": round(rnd.uniform(0, 4_000), 2) if resolved else 0.0})

    # --- deliberately defective cases (DQ demonstrations)
    defects = [
        {"prioritycode": 9},                                            # invalid option set -> quarantine
        {"alsa_costgbp": -250.0},                                        # negative cost -> quarantine
        {"alsa_resolvedon": iso(now - timedelta(days=30)), "createdon": iso(now - timedelta(days=10))},
        {"ticketnumber": "LEGACY-77"},                                   # format warn only
        {"_customerid_value": gid("unit", "ghost")},                     # orphan unit -> warn
    ]
    for d, defect in enumerate(defects):
        base = {"incidentid": gid("defect", d), "ticketnumber": f"CAS-{90000 + d:05d}-DEF00{d}",
                "title": "Imported from legacy tracker", "_customerid_value": gid("unit", 1),
                "_alsa_equipmentid_value": gid("eq", 2), "prioritycode": 2, "casetypecode": 2, "statecode": 0,
                "createdon": iso(now - timedelta(days=5)), "modifiedon": iso(now - timedelta(hours=1)),
                "alsa_resolvedon": None, "alsa_slatargethours": 48, "alsa_costgbp": 10.0}
        dv.upsert("incidents", base | defect)
    return dv


def apply_batch_2(dv: FakeDataverse, now: datetime | None = None, seed: int = 1815) -> dict:
    """Simulate a day of change. Returns what was changed (used by tests to assert outcomes)."""
    rnd = random.Random(seed)
    now = now or datetime.now(timezone.utc).replace(microsecond=0)
    units = dv.tables["accounts"]
    renamed = gid("unit", 2)
    u = dict(units[renamed])
    u.update(name="Severn & Avon Field Unit", modifiedon=iso(now))
    dv.upsert("accounts", u)
    moved = gid("unit", 4)
    u = dict(units[moved])
    u.update(alsa_region=1, modifiedon=iso(now))
    dv.upsert("accounts", u)

    open_cases = sorted((c for c in dv.tables["incidents"].values()
                         if c["statecode"] == 0 and c["ticketnumber"].startswith("CAS-1")),
                        key=lambda c: c["ticketnumber"])
    resolved_ids = []
    for c in rnd.sample(open_cases, min(10, len(open_cases))):
        c = dict(c)
        c.update(statecode=1, alsa_resolvedon=iso(now - timedelta(minutes=5)), modifiedon=iso(now),
                 alsa_costgbp=round(rnd.uniform(50, 1500), 2))
        dv.upsert("incidents", c)
        resolved_ids.append(c["incidentid"])

    deleted = gid("case", 7)
    dv.delete("incidents", deleted)

    new_ids = []
    for k in range(1000, 1015):
        cid = gid("case", k)
        dv.upsert("incidents", {
            "incidentid": cid, "ticketnumber": f"CAS-{10000 + k:05d}-{uuid.uuid5(NS, str(k)).hex[:6].upper()}",
            "title": rnd.choice(TITLES), "_customerid_value": renamed,
            "_alsa_equipmentid_value": gid("eq", rnd.randint(0, 39)), "prioritycode": 1, "casetypecode": 2,
            "statecode": 0, "createdon": iso(now - timedelta(minutes=30)), "modifiedon": iso(now),
            "alsa_resolvedon": None, "alsa_slatargethours": 8, "alsa_costgbp": 0.0})
        new_ids.append(cid)
    return {"renamed_unit": renamed, "moved_unit": moved, "resolved": resolved_ids,
            "deleted_case": deleted, "new_cases": new_ids}


def asset_events(n: int = 200, seed: int = 1066, now: datetime | None = None) -> list[str]:
    rnd = random.Random(seed)
    now = now or datetime.now(timezone.utc)
    out = []
    for i in range(n):
        frm, to = rnd.sample(DEPOTS, 2)
        t = now - timedelta(hours=rnd.randint(1, 24 * 60))
        out.append(json.dumps({
            "specversion": "1.0", "id": gid("evt", i), "source": f"/depots/{frm.lower()}/scanner-01",
            "type": "uk.gov.alsa.asset.moved", "time": iso(t),
            "data": {"asset_tag": f"AT-{400000 + rnd.randint(0, 39):06d}", "from_depot": frm, "to_depot": to,
                     "moved_at": iso(t), "distance_km": round(rnd.uniform(20, 600), 1)}}))
    out.append(out[0])                                  # duplicate delivery (at-least-once semantics)
    out.append('{"specversion": "1.0", "id": "x"}')     # malformed -> dead letter
    out.append("not json at all")                        # garbage -> dead letter
    return out
