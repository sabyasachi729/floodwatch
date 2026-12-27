"""Worldwide adapters: parsing captured-shape payloads, unit conversion,
unified schema, scheduler automation, migration preserving old data."""
from __future__ import annotations

import datetime as dt
import os
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.setdefault("DATABASE_URL", "sqlite://")

from app import db  # noqa: E402
from pipeline import sources  # noqa: E402


def test_usgs_parse_unit_conversion():
    payload = {"value": {"timeSeries": [
        {"sourceInfo": {"siteName": "MISSISSIPPI RIVER AT ST. LOUIS, MO",
                        "siteCode": [{"value": "07010000"}],
                        "geoLocation": {"geogLocation": {"latitude": 38.629,
                                                         "longitude": -90.18}}},
         "variable": {"variableCode": [{"value": "00065"}], "unit": {"unitCode": "ft"}},
         "values": [{"value": [{"value": "10.0", "dateTime": "2026-12-27T00:00:00.000-06:00"}]}]},
        {"sourceInfo": {"siteName": "MISSISSIPPI RIVER AT ST. LOUIS, MO",
                        "siteCode": [{"value": "07010000"}],
                        "geoLocation": {"geogLocation": {"latitude": 38.629,
                                                         "longitude": -90.18}}},
         "variable": {"variableCode": [{"value": "00060"}],
                      "unit": {"unitCode": "ft3/s"}},
         "values": [{"value": [{"value": "1000", "dateTime": "2026-12-27T00:00:00.000-06:00"}]}]},
    ]}}
    stations, readings = sources.parse_usgs(payload)
    assert stations[0]["station_id"] == "us:07010000"
    assert stations[0]["country"] == "United States"
    item = readings["us:07010000"][0]
    assert item["value"] == pytest.approx(3.048)          # 10 ft -> m
    assert item["flow_cms"] == pytest.approx(28.3168, abs=0.001)


def test_canada_parse():
    feats = [{"geometry": {"coordinates": [-114.07, 51.05]},
              "properties": {"STATION_NUMBER": "05BH004",
                             "STATION_NAME": "BOW RIVER AT CALGARY",
                             "PROV_TERR_STATE_LOC": "AB",
                             "DATETIME": "2026-12-27T03:10:00Z",
                             "LEVEL": 0.825, "DISCHARGE": 42.0}}]
    stations, readings = sources.parse_canada(feats)
    assert stations[0]["river"] == "Bow River"
    assert stations[0]["continent"] == "North America"
    assert readings["ca:05BH004"][0]["value"] == 0.825
    assert readings["ca:05BH004"][0]["flow_cms"] == 42.0


def test_ireland_parse():
    payload = {"features": [{"geometry": {"coordinates": [-7.57, 54.83]},
                             "properties": {"station_ref": "0000001041",
                                            "station_name": "Sandy Mills",
                                            "sensor_ref": "0001", "region_id": 3,
                                            "csv_file": "/data/month/01041_0001.csv"}}]}
    st = sources.parse_ireland_latest(payload)
    assert st[0]["name"] == "Sandy Mills" and st[0]["lat"] == 54.83
    items = sources.parse_ireland_csv(
        "datetime,value\n2026-12-27 03:00,0.335\n2026-12-27 03:15,0.340\n")
    assert items[0]["value"] == 0.335 and items[0]["dateTime"].endswith("Z")


def test_pegel_station_selection_prefers_regular_gauges():
    def station(name, km, equidistance):
        return {"uuid": name, "number": "1", "shortname": name, "longname": name,
                "km": km, "latitude": 50.0, "longitude": 7.0,
                "water": {"shortname": "RHEIN", "longname": "RHEIN"},
                "timeseries": [{"shortname": "W", "equidistance": equidistance}]}
    payload = [station("TIDAL", 10, 1), station("REGULAR", 20, 15)]
    chosen = sources.parse_pegel_stations(payload, 12)
    assert [c["shortname"] for c in chosen] == ["REGULAR"]


def test_bom_and_ana_parse():
    items = sources.parse_bom_values(
        [{"data": [["2026-12-25T00:00:00.000+10:00", 0.614]]}])
    assert items[0]["value"] == 0.614
    xml = ("<DadosHidrometereologicos><CodEstacao>14990000</CodEstacao>"
           "<DataHora>2026-12-25 01:00:00 </DataHora><Vazao>100.5</Vazao>"
           "<Nivel>1839.00</Nivel><Chuva>0.00</Chuva></DadosHidrometereologicos>")
    ana = sources.parse_ana_xml(xml)
    assert ana[0]["value"] == pytest.approx(18.39)        # cm -> m
    assert ana[0]["flow_cms"] == 100.5
    assert ana[0]["dateTime"] == "2026-12-25T04:00:00Z"   # UTC-3 -> UTC


def test_unified_schema_keys():
    for key, meta in sources.SOURCE_META.items():
        assert meta["country"] and meta["continent"] and meta["endpoint"]
    assert set(sources.enabled_sources()) <= set(sources.SOURCE_META)


def test_scheduler_automation_fires_and_pauses():
    from pipeline.scheduler import Scheduler
    calls = []

    class FakeRunner:
        def run_all(self, trigger):
            calls.append(trigger)
            return {"run_id": len(calls), "status": "success"}

    sched = Scheduler(lambda: FakeRunner(), interval_seconds=1,
                      first_delay_seconds=0)
    sched.start()
    deadline = time.time() + 5
    while len(calls) < 2 and time.time() < deadline:
        time.sleep(0.1)
    sched.pause()
    count_at_pause = len(calls)
    time.sleep(1.6)
    sched.stop()
    assert count_at_pause >= 2           # fired without manual trigger
    assert len(calls) == count_at_pause  # pause really pauses
    assert sched.state()["run_count"] == len(calls)


def test_migration_preserves_existing_uk_data(tmp_path):
    """Old-schema DB (pre-worldwide) upgrades in place, data intact."""
    from sqlalchemy import create_engine, text
    url = f"sqlite:///{tmp_path}/old.db"
    eng = create_engine(url)
    with eng.begin() as conn:
        conn.execute(text(
            "CREATE TABLE stations (station_id VARCHAR(60) PRIMARY KEY, "
            "name VARCHAR(200), river VARCHAR(200), catchment VARCHAR(200), "
            "town VARCHAR(200), region VARCHAR(200), lat FLOAT, lon FLOAT, "
            "typical_low_m FLOAT, typical_high_m FLOAT, max_on_record_m FLOAT, "
            "datum_m FLOAT, source VARCHAR(60), updated_at DATETIME)"))
        conn.execute(text(
            "CREATE TABLE readings (station_id VARCHAR(60), ts DATETIME, "
            "level_m FLOAT, PRIMARY KEY (station_id, ts))"))
        conn.execute(text(
            "CREATE TABLE station_current (station_id VARCHAR(60) PRIMARY KEY, "
            "latest_ts DATETIME, latest_level_m FLOAT, typical_high_m FLOAT, "
            "pct_of_typical_high FLOAT, rise_m_per_h FLOAT, change_24h_m FLOAT, "
            "rain_24h_mm FLOAT, rain_72h_mm FLOAT, hours_to_typical_high FLOAT, "
            "status VARCHAR(30), computed_at DATETIME)"))
        conn.execute(text(
            "INSERT INTO stations VALUES ('E10440','Halfway Bridge','River Lod',"
            "'','','',50.9,-0.6,0.1,0.42,1.2,10.0,'ea',NULL)"))
        conn.execute(text(
            "INSERT INTO readings VALUES ('E10440','2026-12-26 00:00:00',0.25)"))
    eng2 = db.init_db(create_engine(url))
    with eng2.connect() as conn:
        row = conn.execute(text(
            "SELECT country, continent FROM stations WHERE station_id='E10440'"
        )).first()
        assert row[0] == "United Kingdom" and row[1] == "Europe"
        assert conn.execute(text("SELECT COUNT(*) FROM readings")).scalar() == 1
        cols = {r[1] for r in conn.execute(text("PRAGMA table_info(readings)"))}
        assert "flow_cms" in cols
