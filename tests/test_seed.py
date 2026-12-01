from alsa_platform.ingestion.dataverse_seed import ACCOUNT_COLUMNS, _incident_body, _seedable
from alsa_platform.testing.sample_data import build_source


def test_incident_body_binds_lookups_and_backdates_on_create_only():
    src = build_source(n_cases=5)
    case = next(iter(src.tables["incidents"].values()))
    body = _incident_body(case, create=True)
    assert body["customerid_account@odata.bind"].startswith("/accounts(")
    assert body["alsa_EquipmentId@odata.bind"].startswith("/alsa_equipments(")
    assert body["overriddencreatedon"] == case["createdon"]
    assert "overriddencreatedon" not in _incident_body(case, create=False)


def test_defects_dataverse_would_reject_are_not_seeded():
    src = build_source(n_cases=5)
    known = set(src.tables["accounts"])
    seedable = [c for c in src.tables["incidents"].values() if _seedable(c, known)]
    assert len(src.tables["incidents"]) - len(seedable) == 2     # invalid choice + orphan account


def test_choice_values_match_ingestion_config():
    from alsa_platform.config import load_entities
    region = next(c for c in ACCOUNT_COLUMNS if c["SchemaName"] == "alsa_Region")
    values = {o["Value"] for o in region["OptionSet"]["Options"]}
    assert values == set(load_entities()["account"].option_sets["alsa_region"])
