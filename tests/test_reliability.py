"""Per-country reliability: US/UK/Australia intermittency fixes,
honest freshness wording, adaptive cadence."""
from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import insert

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.setdefault("DATABASE_URL", "sqlite:///:memory:")

from app import db  # noqa: E402
from app.country_health import country_health  # noqa: E402
from pipeline import ingest, quality, sources  # noqa: E402
from pipeline.ingest import FetchError  # noqa: E402

NOW = dt.datetime(2026, 12, 27, 12, 0, tzinfo=dt.timezone.utc)


def test_global_request_concurrency_is_capped():
    # Unbounded bursts (14 sources x station pools) timed out live
    # while single requests answered in <3s.
    assert ingest._REQUEST_SEMAPHORE._value <= 24


def test_usgs_retries_chunk_on_alternate_host(monkeypatch):
    calls = []

    def fake_fetch(url, params=None, timeout=45, retries=None):
        calls.append(url)
        if "nwis.waterservices" not in url:
            raise FetchError("the source took too long to answer (timeout)")
        return {"value": {"timeSeries": [{
            "sourceInfo": {"siteCode": [{"value": "07010000"}],
                           "siteName": "Mississippi River at St. Louis",
                           "geoLocation": {"geogLocation":
                                           {"latitude": 38.6,
                                            "longitude": -90.18}}},
            "variable": {"variableCode": [{"value": "00065"}],
                         "unit": {"unitCode": "ft"}},
            "values": [{"value": [{"dateTime": "2026-12-27T11:45:00.000Z",
                                   "value": "10.0"}]}]}]}}

    monkeypatch.setattr(sources, "fetch_json", fake_fetch)
    res = sources.fetch_us(NOW - dt.timedelta(hours=2), 2)
    assert res.stations and res.readings[res.stations[0]["station_id"]]
    assert any("nwis.waterservices" in c for c in calls)


def test_germany_current_measurement_fallback_and_warning(monkeypatch):
    catalogue = [{
        "uuid": "u1", "shortname": "TEST", "longname": "Test Gauge",
        "latitude": 50.0, "longitude": 8.0, "agency": "WSV", "km": 1,
        "water": {"shortname": "RHEIN", "longname": "Rhein"},
        "timeseries": [{"shortname": "W", "equidistance": 15,
                        "currentMeasurement": {
                            "timestamp": "2026-12-27T12:15:00+01:00",
                            "value": 269.0}}]}]
    sources._METADATA_CACHE.clear()
    monkeypatch.setattr(
        sources, "fetch_json",
        lambda url, params=None, timeout=45, retries=None:
            catalogue if "stations.json" in url else (_ for _ in ()).throw(
                FetchError("the source took too long to answer (timeout)")))
    res = sources.fetch_de(NOW - dt.timedelta(hours=2), 12)
    assert len(res.stations) == 1
    items = res.readings[res.stations[0]["station_id"]]
    assert items and items[0]["value"] == pytest.approx(2.69)


def test_australia_dead_picks_replaced_and_empty_stations_kept(monkeypatch):
    numbers = [s[0] for s in sources.AU_SITES]
    assert "425056" not in numbers and "410002" not in numbers
    assert "405270" not in numbers
    assert "42500201" in numbers and "405276" in numbers
    sources._METADATA_CACHE.clear()
    monkeypatch.setattr(
        sources, "fetch_json",
        lambda url, params=None, timeout=45, retries=None: [])
    res = sources.fetch_au(NOW - dt.timedelta(days=7), 12)
    # Stations stay visible with an honest warning, never vanish.
    assert len(res.stations) == len(sources.AU_SITES)
    assert "no" in res.warning and "last good data" in res.warning


def test_modelled_chunk_failure_does_not_blank_all_countries(monkeypatch):
    calls = {"n": 0}

    def fake_fetch(url, params=None, timeout=45, retries=None):
        calls["n"] += 1
        if calls["n"] == 1:
            raise FetchError("could not connect (network or the source is down)")
        lats = params["latitude"].split(",")
        return [{"daily": {"time": ["2026-12-27"],
                           "river_discharge": [100.0]}} for _ in lats]

    monkeypatch.setattr(sources, "fetch_json", fake_fetch)
    res = sources.fetch_omf(NOW - dt.timedelta(days=2), 12)
    assert res.stations  # other chunks landed
    assert "last good data" in res.warning


def _engine(tmp_path):
    return db.init_db(db.get_engine(f"sqlite:///{tmp_path}/h.db"))


def _station(sid, country, continent, source, kind="level"):
    return {"station_id": sid, "name": sid, "river": "River",
            "country": country, "continent": continent, "source": source,
            "value_kind": kind, "lat": 1.0, "lon": 2.0,
            "timezone": "UTC", "updated_at": NOW}


def test_country_health_daily_normal_but_fast_gauge_old_is_stale(tmp_path):
    engine = _engine(tmp_path)
    with engine.begin() as conn:
        conn.execute(insert(db.stations), [
            _station("fi:1", "Finland", "Europe", "fi"),
            _station("ea:1", "United Kingdom", "Europe", "ea"),
            _station("au:1", "Australia", "Oceania", "au"),
            _station("omf:nile", "Egypt", "Africa", "omf", "discharge"),
        ])
        conn.execute(insert(db.readings), [
            # Finland daily: 36h old is normal for its publish pace.
            {"station_id": "fi:1", "ts": NOW - dt.timedelta(hours=36),
             "level_m": 1.0, "flow_cms": None},
            # UK 15-minute gauges silent 9h: genuinely old.
            {"station_id": "ea:1", "ts": NOW - dt.timedelta(hours=9),
             "level_m": 1.0, "flow_cms": None},
            # Australia hourly series lagging 49h: within its honest
            # lag allowance, explained not alarmed.
            {"station_id": "au:1", "ts": NOW - dt.timedelta(hours=49),
             "level_m": 1.0, "flow_cms": None},
            {"station_id": "omf:nile", "ts": NOW - dt.timedelta(hours=12),
             "level_m": 900.0, "flow_cms": 900.0},
        ])
        conn.execute(insert(db.source_health), [
            {"run_id": 1, "source": src, "country": c, "status": "ok",
             "stations": 1, "readings": 1, "latest_reading_ts": NOW,
             "message": "", "checked_at": NOW}
            for src, c in [("fi", "Finland"), ("ea", "United Kingdom"),
                           ("au", "Australia"), ("omf", "Many (modelled)")]])
    rows = {r["country"]: r for r in country_health(engine, now=NOW)}
    assert rows["Finland"]["status"] == "ok"
    assert "daily" in rows["Finland"]["message"]
    assert rows["United Kingdom"]["status"] == "stale"
    assert "agency's newest reading is 9 h old" in rows["United Kingdom"]["message"]
    assert rows["Australia"]["status"] == "ok"
    assert "lag" in rows["Australia"]["message"]
    assert rows["Egypt"]["status"] == "ok"
    assert "Modelled estimate only" in rows["Egypt"]["message"]


def test_quality_freshness_uses_agency_pace():
    stations = pd.DataFrame([
        {"station_id": "fi:1", "source": "fi"},
        {"station_id": "ea:1", "source": "ea"},
        {"station_id": "omf:1", "source": "omf"},
    ])
    readings = pd.DataFrame([
        {"station_id": "fi:1", "ts": NOW - dt.timedelta(hours=36),
         "level_m": 1.0},
        {"station_id": "ea:1", "ts": NOW - dt.timedelta(hours=9),
         "level_m": 1.0},
        {"station_id": "omf:1", "ts": NOW - dt.timedelta(hours=30),
         "level_m": 5.0},
    ])
    checks, _ = quality.run_quality_checks(
        stations, readings, pd.DataFrame(), 0, 3, NOW)
    fresh = next(c for c in checks if c["check_name"] == "station_freshness")
    assert fresh["value"] == 1  # only the silent UK gauge
    assert "publish pace" in fresh["detail"]


def test_poland_timeout_fits_source_deadline(monkeypatch):
    seen = {}

    def fake_fetch(url, params=None, timeout=45, retries=None):
        seen.update(timeout=timeout, retries=retries)
        return []

    monkeypatch.setattr(sources, "fetch_json", fake_fetch)
    sources.fetch_pl(NOW, 12)
    # Worst case must fit inside the 35s per-source deadline.
    assert seen["timeout"] * seen["retries"] < 35
