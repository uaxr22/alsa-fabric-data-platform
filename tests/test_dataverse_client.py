import pytest

from alsa_platform.ingestion.dataverse_client import DataverseClient, DataverseConfig, DataverseError
from alsa_platform.testing.fake_dataverse import FakeDataverse


def _client(dv, **kw):
    return DataverseClient(DataverseConfig("https://alsa-dev.crm11.dynamics.com", **kw),
                           token_provider=lambda: "t", session=dv, sleep=lambda s: None)


@pytest.fixture
def dv():
    d = FakeDataverse(page_size=3)
    d.register("accounts", "accountid")
    for i in range(7):
        d.upsert("accounts", {"accountid": f"a{i}", "name": f"Unit {i}"})
    return d


def test_initial_snapshot_follows_paging_and_returns_delta_link(dv):
    res = _client(dv).extract_changes("accounts", ["accountid", "name"], "accountid")
    assert len(res.records) == 7
    assert res.pages == 3
    assert "$deltatoken=" in res.delta_link
    assert all(r["_is_deleted"] is False for r in res.records)


def test_delta_link_returns_only_changes_and_tombstones(dv):
    client = _client(dv)
    first = client.extract_changes("accounts", ["accountid", "name"], "accountid")
    dv.upsert("accounts", {"accountid": "a1", "name": "Renamed"})
    dv.upsert("accounts", {"accountid": "a9", "name": "New"})
    dv.delete("accounts", "a3")
    second = client.extract_changes("accounts", ["accountid", "name"], "accountid", first.delta_link)
    by_id = {r["accountid"]: r for r in second.records}
    assert set(by_id) == {"a1", "a9", "a3"}
    assert by_id["a3"]["_is_deleted"] is True
    assert by_id["a1"]["name"] == "Renamed"
    assert second.deleted == 1
    third = client.extract_changes("accounts", ["accountid"], "accountid", second.delta_link)
    assert third.records == []


def test_retries_on_service_protection_429():
    d = FakeDataverse(throttle_first_n=2)
    d.register("accounts", "accountid")
    d.upsert("accounts", {"accountid": "x"})
    res = _client(d).extract_changes("accounts", [], "accountid")
    assert len(res.records) == 1
    assert len(d.calls) == 3


def test_gives_up_after_max_retries():
    d = FakeDataverse(throttle_first_n=10)
    d.register("accounts", "accountid")
    with pytest.raises(DataverseError):
        _client(d, max_retries=3).extract_changes("accounts", [], "accountid")


def test_unknown_entity_raises(dv):
    with pytest.raises(DataverseError, match="404"):
        _client(dv).extract_changes("nopes", [], "id")


def test_headers_request_change_tracking_and_formatted_values(dv):
    h = _client(dv)._headers(track_changes=True)
    assert "odata.track-changes" in h["Prefer"]
    assert "odata.maxpagesize=5000" in h["Prefer"]
    assert h["Authorization"] == "Bearer t"
