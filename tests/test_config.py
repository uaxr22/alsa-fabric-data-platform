from alsa_platform.config import deep_merge, load_dq_rules, load_entities, load_environment


def test_entities_are_complete():
    entities = load_entities()
    assert set(entities) == {"account", "equipment", "incident"}
    for e in entities.values():
        assert e.keys[0] in e.select, f"{e.name}: key must be selected"
        assert set(e.types) <= set(e.select), f"{e.name}: typed column not selected"
        assert set(e.option_sets) <= set(e.select)


def test_every_silver_table_has_dq_rules_with_valid_columns():
    entities = load_entities()
    for e in entities.values():
        rules = load_dq_rules(e.silver_table)
        assert rules, f"no DQ rules for {e.silver_table}"
        silver_cols = {e.column_map.get(c, c) for c in e.select}
        silver_cols |= {f"{e.column_map.get(c, c)}_label" for c in e.option_sets}
        for r in rules:
            if "column" in r:
                assert r["column"] in silver_cols, f"{r['name']} references unknown column {r['column']}"


def test_environment_overlay():
    prod = load_environment("prod")
    assert prod["fabric"]["workspace"] == "ALSA-DataPlatform-PROD"
    assert prod["dq"]["quarantine_threshold_pct"] == 2.0
    assert prod["fabric"]["lakehouses"]["gold"] == "lh_gold"     # inherited from base
    assert deep_merge({"a": {"b": 1, "c": 2}}, {"a": {"c": 3}}) == {"a": {"b": 1, "c": 3}}
