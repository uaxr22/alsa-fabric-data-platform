"""Provision the ALSA schema in a Dataverse environment and load synthetic data (DEV / trial only).

    provision_schema(client)   # publisher, solution, alsa_equipment table, alsa_* columns, lookup, change tracking
    seed_day1(client)          # ~12 units, 42 equipment, N cases (some resolved, some deliberately defective)
    seed_day2(client)          # a working day of change: rename, region move, resolutions, a delete, new cases

Everything is idempotent (metadata checked before create, records upserted by fixed GUIDs) and all data is
synthetic. Never run against production: guarded by ``allow_writes`` and the environment name.
"""

from __future__ import annotations

import logging
from typing import Any

from alsa_platform.ingestion.dataverse_client import DataverseClient, DataverseError
from alsa_platform.testing.sample_data import apply_batch_2, build_source

log = logging.getLogger("alsa.seed")
SOLUTION = "ALSADataPlatform"
SOL_HDR = {"MSCRM.SolutionUniqueName": SOLUTION}


def _label(text: str) -> dict:
    return {"@odata.type": "Microsoft.Dynamics.CRM.Label",
            "LocalizedLabels": [{"@odata.type": "Microsoft.Dynamics.CRM.LocalizedLabel", "Label": text,
                                 "LanguageCode": 1033}]}


def _picklist(schema: str, display: str, options: dict[int, str]) -> dict:
    return {"@odata.type": "Microsoft.Dynamics.CRM.PicklistAttributeMetadata", "SchemaName": schema,
            "DisplayName": _label(display), "RequiredLevel": {"Value": "None"},
            "OptionSet": {"@odata.type": "Microsoft.Dynamics.CRM.OptionSetMetadata", "IsGlobal": False,
                          "OptionSetType": "Picklist",
                          "Options": [{"Value": v, "Label": _label(lbl)} for v, lbl in options.items()]}}


def _string(schema: str, display: str, primary: bool = False, length: int = 100) -> dict:
    return {"@odata.type": "Microsoft.Dynamics.CRM.StringAttributeMetadata", "SchemaName": schema,
            "DisplayName": _label(display), "MaxLength": length, "FormatName": {"Value": "Text"},
            "IsPrimaryName": primary,
            "RequiredLevel": {"Value": "ApplicationRequired" if primary else "None"}}


def _int(schema: str, display: str) -> dict:
    return {"@odata.type": "Microsoft.Dynamics.CRM.IntegerAttributeMetadata", "SchemaName": schema,
            "DisplayName": _label(display), "RequiredLevel": {"Value": "None"}, "Format": "None",
            "MinValue": 0, "MaxValue": 100000}


def _decimal(schema: str, display: str) -> dict:
    # Negative values allowed on purpose: the DQ layer, not the source, is where we prove the cost rule.
    return {"@odata.type": "Microsoft.Dynamics.CRM.DecimalAttributeMetadata", "SchemaName": schema,
            "DisplayName": _label(display), "RequiredLevel": {"Value": "None"}, "Precision": 2,
            "MinValue": -100000000, "MaxValue": 100000000}


def _datetime(schema: str, display: str, date_only: bool = False) -> dict:
    return {"@odata.type": "Microsoft.Dynamics.CRM.DateTimeAttributeMetadata", "SchemaName": schema,
            "DisplayName": _label(display), "RequiredLevel": {"Value": "None"},
            "Format": "DateOnly" if date_only else "DateAndTime",
            "DateTimeBehavior": {"Value": "DateOnly" if date_only else "UserLocal"}}


ACCOUNT_COLUMNS = [
    _picklist("alsa_Region", "ALSA Region", {1: "North", 2: "Midlands", 3: "South West", 4: "South East",
                                             5: "Scotland", 6: "Wales", 7: "Northern Ireland"}),
    _picklist("alsa_UnitType", "ALSA Unit Type", {100: "Depot", 200: "Regional Hub", 300: "Field Unit",
                                                  400: "Headquarters"}),
]
EQUIPMENT_COLUMNS = [
    _string("alsa_AssetTag", "Asset Tag", length=20),
    _picklist("alsa_Category", "Category", {1: "Vehicle", 2: "Communications", 3: "Power Generation",
                                            4: "Medical", 5: "Shelter", 6: "Tooling"}),
    _string("alsa_HomeDepot", "Home Depot"),
    _datetime("alsa_CommissionedDate", "Commissioned", date_only=True),
    _decimal("alsa_ReplacementValueGBP", "Replacement Value (GBP)"),
]
INCIDENT_COLUMNS = [
    _datetime("alsa_ResolvedOn", "ALSA Resolved On"),
    _int("alsa_SlaTargetHours", "ALSA SLA Target (h)"),
    _decimal("alsa_CostGBP", "ALSA Cost (GBP)"),
]


# --------------------------------------------------------------------------- metadata
def _exists(client: DataverseClient, path: str) -> bool:
    try:
        client.get_json(path)
        return True
    except DataverseError as exc:
        if "404" in str(exc):
            return False
        raise


def _ensure_publisher_and_solution(client: DataverseClient) -> None:
    pubs = client.get_json("publishers?$select=publisherid&$filter=customizationprefix eq 'alsa'")["value"]
    if pubs:
        pub_id = pubs[0]["publisherid"]
    else:
        pub_id = client.write("POST", "publishers", {
            "uniquename": "alsa", "friendlyname": "ALSA (fictitious)", "customizationprefix": "alsa",
            "customizationoptionvalueprefix": 72700, "description": "Synthetic demo publisher"})["publisherid"]
    sols = client.get_json(f"solutions?$select=solutionid&$filter=uniquename eq '{SOLUTION}'")["value"]
    if not sols:
        client.write("POST", "solutions", {"uniquename": SOLUTION, "friendlyname": "ALSA Data Platform (demo)",
                                           "version": "1.0.0.0", "publisherid@odata.bind": f"/publishers({pub_id})"})


def _ensure_columns(client: DataverseClient, entity: str, columns: list[dict]) -> list[str]:
    created = []
    for col in columns:
        logical = col["SchemaName"].lower()
        if not _exists(client, f"EntityDefinitions(LogicalName='{entity}')/Attributes(LogicalName='{logical}')"):
            client.write("POST", f"EntityDefinitions(LogicalName='{entity}')/Attributes", col,
                         extra_headers=SOL_HDR)
            created.append(f"{entity}.{logical}")
    return created


def _ensure_change_tracking(client: DataverseClient, entity: str) -> bool:
    meta = client.get_json(f"EntityDefinitions(LogicalName='{entity}')")
    if meta.get("ChangeTrackingEnabled"):
        return False
    meta["ChangeTrackingEnabled"] = True
    client.write("PUT", f"EntityDefinitions(LogicalName='{entity}')", meta,
                 extra_headers=SOL_HDR | {"MSCRM.MergeLabels": "true"})
    return True


def provision_schema(client: DataverseClient) -> dict[str, Any]:
    report: dict[str, Any] = {"created": []}
    _ensure_publisher_and_solution(client)
    if not _exists(client, "EntityDefinitions(LogicalName='alsa_equipment')"):
        client.write("POST", "EntityDefinitions", {
            "@odata.type": "Microsoft.Dynamics.CRM.EntityMetadata", "SchemaName": "alsa_Equipment",
            "DisplayName": _label("Equipment"), "DisplayCollectionName": _label("Equipment"),
            "Description": _label("ALSA managed equipment (synthetic demo)"),
            "OwnershipType": "OrganizationOwned", "HasActivities": False, "HasNotes": False, "IsActivity": False,
            "ChangeTrackingEnabled": True,
            "Attributes": [_string("alsa_Name", "Name", primary=True)]}, extra_headers=SOL_HDR)
        report["created"].append("table alsa_equipment")
    report["created"] += _ensure_columns(client, "alsa_equipment", EQUIPMENT_COLUMNS)
    report["created"] += _ensure_columns(client, "account", ACCOUNT_COLUMNS)
    report["created"] += _ensure_columns(client, "incident", INCIDENT_COLUMNS)
    if not _exists(client, "EntityDefinitions(LogicalName='incident')/Attributes(LogicalName='alsa_equipmentid')"):
        client.write("POST", "RelationshipDefinitions", {
            "@odata.type": "Microsoft.Dynamics.CRM.OneToManyRelationshipMetadata",
            "SchemaName": "alsa_equipment_incident", "ReferencedEntity": "alsa_equipment",
            "ReferencedAttribute": "alsa_equipmentid", "ReferencingEntity": "incident",
            "CascadeConfiguration": {"Assign": "NoCascade", "Delete": "RemoveLink", "Merge": "NoCascade",
                                     "Reparent": "NoCascade", "Share": "NoCascade", "Unshare": "NoCascade"},
            "Lookup": {"@odata.type": "Microsoft.Dynamics.CRM.LookupAttributeMetadata",
                       "SchemaName": "alsa_EquipmentId", "DisplayName": _label("Equipment"),
                       "RequiredLevel": {"Value": "None"}}}, extra_headers=SOL_HDR)
        report["created"].append("lookup incident.alsa_equipmentid")
    report["change_tracking_enabled"] = [e for e in ("account", "incident", "alsa_equipment")
                                         if _ensure_change_tracking(client, e)]
    client.write("POST", "PublishAllXml", {})
    return report


# --------------------------------------------------------------------------- data
def _account_body(r: dict) -> dict:
    body = {"name": r["name"], "accountnumber": r["accountnumber"], "alsa_region": r["alsa_region"],
            "alsa_unittype": r["alsa_unittype"]}
    if r.get("_parentaccountid_value"):
        body["parentaccountid@odata.bind"] = f"/accounts({r['_parentaccountid_value']})"
    return body


def _equipment_body(r: dict) -> dict:
    return {k: r[k] for k in ("alsa_name", "alsa_assettag", "alsa_category", "alsa_homedepot",
                              "alsa_commissioneddate", "alsa_replacementvaluegbp")}


def _incident_body(r: dict, create: bool) -> dict:
    body = {"title": r["title"], "prioritycode": r["prioritycode"], "casetypecode": r["casetypecode"],
            "alsa_slatargethours": r["alsa_slatargethours"], "alsa_costgbp": r["alsa_costgbp"],
            "alsa_resolvedon": r["alsa_resolvedon"],
            "customerid_account@odata.bind": f"/accounts({r['_customerid_value']})",
            "alsa_EquipmentId@odata.bind": f"/alsa_equipments({r['_alsa_equipmentid_value']})"}
    if create:
        body["ticketnumber"] = r["ticketnumber"]
        body["overriddencreatedon"] = r["createdon"]     # back-date history (create only)
    return body


def _upsert(client: DataverseClient, entity_set: str, rid: str, body: dict) -> None:
    client.write("PATCH", f"{entity_set}({rid})", body)


def _create_if_absent(client: DataverseClient, entity_set: str, rid: str, body: dict) -> bool:
    try:
        client.write("PATCH", f"{entity_set}({rid})", body, extra_headers={"If-None-Match": "*"})
        return True
    except DataverseError as exc:
        if " 412 " in str(exc):           # already exists
            return False
        raise


def _resolve(client: DataverseClient, incident_id: str) -> None:
    try:
        client.write("POST", "CloseIncident", {
            "IncidentResolution": {"subject": "Resolved (synthetic)",
                                   "incidentid@odata.bind": f"/incidents({incident_id})"},
            "Status": 5})
    except DataverseError as exc:
        if "already" not in str(exc).lower() and "state" not in str(exc).lower():
            raise


def _seedable(case: dict, known_accounts: set[str]) -> bool:
    """Dataverse itself rejects invalid choice values and dangling lookups, so those two
    synthetic defects cannot exist at source - only the ones Dataverse accepts are seeded."""
    return case["prioritycode"] in (1, 2, 3) and case["_customerid_value"] in known_accounts


def seed_day1(client: DataverseClient, n_cases: int = 120) -> dict[str, int]:
    src = build_source(n_cases=n_cases)
    accounts = sorted(src.tables["accounts"].values(), key=lambda r: r["_parentaccountid_value"] is not None)
    for r in accounts:
        _upsert(client, "accounts", r["accountid"], _account_body(r))
    for r in src.tables["alsa_equipments"].values():
        _upsert(client, "alsa_equipments", r["alsa_equipmentid"], _equipment_body(r))
    known = set(src.tables["accounts"])
    created = resolved = skipped = 0
    for r in src.tables["incidents"].values():
        if not _seedable(r, known):
            skipped += 1
            continue
        if _create_if_absent(client, "incidents", r["incidentid"], _incident_body(r, create=True)):
            created += 1
        if r["statecode"] == 1:
            _resolve(client, r["incidentid"])
            resolved += 1
    return {"accounts": len(accounts), "equipment": len(src.tables["alsa_equipments"]),
            "incidents_created": created, "incidents_resolved": resolved, "defects_rejected_by_source": skipped}


def seed_day2(client: DataverseClient, n_cases: int = 120) -> dict[str, Any]:
    src = build_source(n_cases=n_cases)
    changes = apply_batch_2(src)
    for uid in (changes["renamed_unit"], changes["moved_unit"]):
        _upsert(client, "accounts", uid, _account_body(src.tables["accounts"][uid]))
    for cid in changes["resolved"]:
        r = src.tables["incidents"][cid]
        _upsert(client, "incidents", cid, {"alsa_resolvedon": r["alsa_resolvedon"], "alsa_costgbp": r["alsa_costgbp"]})
        _resolve(client, cid)
    try:
        client.write("DELETE", f"incidents({changes['deleted_case']})")
    except DataverseError as exc:
        if "404" not in str(exc):
            raise
    for cid in changes["new_cases"]:
        _create_if_absent(client, "incidents", cid, _incident_body(src.tables["incidents"][cid], create=True))
    return {k: (len(v) if isinstance(v, list) else v) for k, v in changes.items()}
