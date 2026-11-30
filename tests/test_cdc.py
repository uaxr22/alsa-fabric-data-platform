import pytest

from alsa_platform.ingestion.cdc import apply_changes, latest_per_key, normalise_delete_flag

pytestmark = pytest.mark.spark
SCHEMA = "id string, name string, v long, _is_deleted boolean"


def _rows(df):
    return {r["id"]: r.asDict() for r in df.collect()}


def test_latest_per_key_keeps_highest_version(spark):
    df = spark.createDataFrame([("a", "old", 1, False), ("a", "new", 3, False), ("b", "b", 1, False)], SCHEMA)
    out = _rows(latest_per_key(df, ["id"], ["v"]))
    assert out["a"]["name"] == "new" and len(out) == 2


def test_apply_changes_insert_update_and_out_of_order(spark):
    current = spark.createDataFrame([("a", "A1", 5, False), ("b", "B1", 5, False)], SCHEMA)
    changes = spark.createDataFrame([("a", "A2", 6, False),   # newer -> wins
                                     ("b", "B0", 4, False),   # late, older replay -> ignored
                                     ("c", "C1", 1, False)], SCHEMA)
    out = _rows(apply_changes(current, changes, ["id"], "v"))
    assert out["a"]["name"] == "A2"
    assert out["b"]["name"] == "B1"
    assert out["c"]["name"] == "C1"


def test_tombstone_soft_deletes_and_keeps_last_attributes(spark):
    current = spark.createDataFrame([("a", "A1", 5, False)], SCHEMA)
    tomb = spark.createDataFrame([("a", None, None, True)], SCHEMA)
    out = _rows(apply_changes(current, tomb, ["id"], "v"))
    assert out["a"]["_is_deleted"] is True
    assert out["a"]["name"] == "A1"
    hard = apply_changes(current, tomb, ["id"], "v", soft_delete=False)
    assert hard.count() == 0


def test_normalise_delete_flag_handles_synapse_link_and_sql_cdc(spark):
    link = spark.createDataFrame([("a", True), ("b", None)], "id string, IsDelete boolean")
    assert {r["id"]: r["_is_deleted"] for r in normalise_delete_flag(link).collect()} == {"a": True, "b": False}
    sql = spark.createDataFrame([("a", 1), ("b", 4)], "id string, `__$operation` int")
    assert {r["id"]: r["_is_deleted"] for r in normalise_delete_flag(sql).collect()} == {"a": True, "b": False}
