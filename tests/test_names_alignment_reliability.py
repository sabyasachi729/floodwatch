"""English names, Thai rename migration, staggered/retry fetching."""
import datetime as dt
import time

from sqlalchemy import create_engine, insert, select

from app import db
from app.config import CONFIG
from pipeline import names as names_mod
from pipeline import sources
from pipeline.lake import LocalLake
from pipeline.runner import Runner

NOW = dt.datetime(2026, 12, 27, tzinfo=dt.timezone.utc)


def test_thai_station_english_from_geocode():
    station = {
        "tele_station_name": {"th": "บ้านโนนตูม"},
        "tele_station_oldcode": "Kh.103",
    }
    geocode = {
        "tumbon_name": {"th": "หมูม่น", "en": "Mu Mon"},
        "province_name": {"th": "อุดรธานี", "en": "Udon Thani"},
    }
    name, river, town, province = names_mod.thai_station_english(
        station, geocode, "Northeast Khong Basin", "ห้วยหลวง")
    assert name == "Kh.103 Mu Mon, Udon Thani"
    assert river == "Huai Luang"
    assert not names_mod.has_thai(name + river)


def test_thai_english_name_field_preferred():
    station = {
        "tele_station_name": {"en": "Khlong Chon Bridge (Ban Sang Sok)",
                              "th": "สะพานคลองส่งน้ำชลประทาน บ้านสร่างโศก"},
        "tele_station_oldcode": "HDA011",
    }
    name, river, _, _ = names_mod.thai_station_english(
        station, {}, "Pasak Basin", "Pasak")
    assert name == "HDA011 Khlong Chon Bridge (Ban Sang Sok)"
    assert river == "Pasak River"


def test_english_river_and_descriptors():
    assert names_mod.english_river("Rhein") == "Rhine River"
    assert names_mod.english_river("Donau") == "Danube River"
    assert names_mod.english_river("Wisła") == "Vistula River"
    assert names_mod.english_river("Labe") == "Elbe River"
    assert names_mod.english_river("TORNEÄLVEN") == "Torneälven River"
    assert names_mod.english_river("แม่น้ำชี", "Chi Basin Basin") == "Chi River"
    assert names_mod.english_label("Standort Bingen") == "Office Bingen"
    assert names_mod.english_label("Porttipahta, ylä") == "Porttipahta (upper)"


def test_station_record_never_thai_primary():
    rec = sources._station(
        station_id="th:3076", name="Kh.103 บ้านโนนตูม",
        river="ห้วยหลวง", catchment="Northeast Khong Basin",
        source="th", country="Thailand", continent="Asia")
    assert rec["name"] == "Kh.103 Mu Mon, Udon Thani"
    assert rec["river"] == "Huai Luang"
    assert "บ้านโนนตูม" in rec["name_original"]


def test_migration_renames_thai_preserving_readings(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path}/old.db", future=True)
    db.metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(insert(db.stations).values(
            station_id="th:3076", name="Kh.103 บ้านโนนตูม",
            river="ห้วยหลวง", catchment="Northeast Khong Basin",
            source="th", country="Thailand", continent="Asia",
            timezone="Asia/Bangkok", value_kind="level"))
        conn.execute(insert(db.readings).values(
            station_id="th:3076", ts=NOW, level_m=203.24))
        conn.execute(insert(db.alerts).values(
            station_id="th:3076", rule="rapid_rise", severity="warning",
            message="rising", dedupe_key="th:3076:rapid:2026-12-27",
            first_seen=NOW, last_seen=NOW, active=True))
    db._initialised.discard(id(engine))
    db.init_db(engine)
    with engine.connect() as conn:
        row = conn.execute(select(db.stations)).mappings().one()
        assert row["name"] == "Kh.103 Mu Mon, Udon Thani"
        assert row["river"] == "Huai Luang"
        assert "บ้านโนนตูม" in row["name_original"]
        assert conn.execute(select(db.readings)).fetchall()
        assert conn.execute(select(db.alerts)).fetchall()


def test_failed_source_retried_inside_cycle(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path}/retry.db", future=True)
    runner = Runner(engine=engine, lake=LocalLake(tmp_path / "lake"))
    monkeypatch.setattr(CONFIG, "sources", "ie,ea")
    monkeypatch.setattr(CONFIG, "source_deadline_seconds", 30)
    monkeypatch.setattr(CONFIG, "fetch_budget_seconds", 90)
    monkeypatch.setattr(CONFIG, "weather_refresh_minutes", 10_000)
    calls = {"ie": 0}

    def flaky_ie(since, limit):
        calls["ie"] += 1
        if calls["ie"] == 1:
            raise sources.FetchError(
                "the source took too long to answer (timeout)")
        result = sources.SourceResult("ie", "Ireland", "Europe")
        result.stations = [sources._station(
            station_id="ie:1", name="Argar", source="ie",
            country="Ireland", continent="Europe")]
        result.readings = {"ie:1": []}
        return result

    def fast_ea(since, known, limit, station_since=None,
                known_metadata=None):
        result = sources.SourceResult("ea", "United Kingdom", "Europe")
        result.stations = [sources._station(
            station_id="ea:1", name="Sharpness", river="River Severn",
            source="ea", country="United Kingdom", continent="Europe")]
        result.readings = {"ea:1": []}
        return result

    monkeypatch.setitem(sources.FETCHERS, "ie", flaky_ie)
    monkeypatch.setattr(sources, "fetch_ea", fast_ea)
    bundle = runner.fetch_live()
    by_key = {r.key: r for r in bundle["source_results"]}
    assert calls["ie"] == 2
    assert by_key["ie"].ok and by_key["ie"].stations
    assert "retry" in by_key["ie"].warning.lower()


def test_stagger_order_flaky_first():
    assert sources.STAGGER_ORDER[:4] == ["ea", "ie", "us", "br"]
    assert set(sources.STAGGER_ORDER) == set(sources.SOURCE_META)


def test_ireland_latest_value_fallback(monkeypatch):
    payload = {"features": [{
        "properties": {
            "station_ref": "0000026020", "station_name": "Argar",
            "sensor_ref": "0001", "region_id": 1,
            "csv_file": "/data/month/26020_0001.csv",
            "datetime": "2026-12-27T12:15:00Z", "value": "0.728",
        },
        "geometry": {"coordinates": [-7.72, 53.76]},
    }]}

    def fake_json(url, params=None, timeout=45, retries=None):
        return payload

    def fake_text(url, params=None, timeout=60, retries=None):
        raise sources.FetchError("the source took too long to answer (timeout)")

    sources._METADATA_CACHE.pop("ie-latest", None)
    monkeypatch.setattr(sources, "fetch_json", fake_json)
    monkeypatch.setattr(sources, "fetch_text", fake_text)
    result = sources.fetch_ie(NOW - dt.timedelta(hours=2), 12)
    assert result.stations and result.readings["ie:0000026020"]
    assert result.readings["ie:0000026020"][0]["value"] == 0.728
