"""Country completeness, last-good-data, 3-minute cadence and speed guards."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import threading
import time
from pathlib import Path

import pytest
from sqlalchemy import insert, select

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.setdefault("DATABASE_URL", "sqlite:////tmp/floodwatch-test.db")

from app import db  # noqa: E402
from app.config import CONFIG, Config  # noqa: E402
from app.country_health import country_health  # noqa: E402
from pipeline import ingest, sources  # noqa: E402
from pipeline.ingest import FetchError  # noqa: E402
from pipeline.runner import Runner  # noqa: E402
from pipeline.scheduler import Scheduler  # noqa: E402

NOW = dt.datetime(2026, 12, 27, 8, 0, tzinfo=dt.timezone.utc)


def _engine(tmp_path):
    return db.init_db(db.get_engine(f"sqlite:///{tmp_path}/health.db"))


def _station(sid, country, continent, source, kind="level"):
    return {
        "station_id": sid, "name": sid, "river": "River", "country": country,
        "continent": continent, "source": source, "value_kind": kind,
        "lat": 1.0, "lon": 2.0, "timezone": "UTC", "updated_at": NOW,
    }


def test_country_health_lists_modelled_countries_and_keeps_us_last_good(tmp_path):
    engine = _engine(tmp_path)
    with engine.begin() as conn:
        conn.execute(insert(db.stations), [
            _station("us:1", "United States", "North America", "us"),
            _station("omf:nile", "Egypt", "Africa", "omf", "discharge"),
            _station("omf:ganges", "India", "Asia", "omf", "discharge"),
            _station("ea:1", "United Kingdom", "Europe", "ea"),
        ])
        conn.execute(insert(db.readings), [
            {"station_id": "us:1", "ts": NOW - dt.timedelta(minutes=15),
             "level_m": 3.0, "flow_cms": 100.0},
            {"station_id": "us:1", "ts": NOW, "level_m": 3.1, "flow_cms": 101.0},
            {"station_id": "omf:nile", "ts": NOW, "level_m": 900.0,
             "flow_cms": 900.0},
            {"station_id": "omf:ganges", "ts": NOW, "level_m": 5000.0,
             "flow_cms": 5000.0},
            {"station_id": "ea:1", "ts": NOW, "level_m": 0.5, "flow_cms": None},
        ])
        conn.execute(insert(db.source_health), [
            {"run_id": 2, "source": "us", "country": "United States",
             "status": "failed", "stations": 0, "readings": 0,
             "latest_reading_ts": None,
             "message": "United States: the source took too long to answer (timeout). Last good data kept.",
             "checked_at": NOW},
            {"run_id": 2, "source": "omf", "country": "Many (modelled)",
             "status": "ok", "stations": 2, "readings": 2,
             "latest_reading_ts": NOW, "message": "", "checked_at": NOW},
            {"run_id": 2, "source": "ea", "country": "United Kingdom",
             "status": "ok", "stations": 1, "readings": 1,
             "latest_reading_ts": NOW, "message": "", "checked_at": NOW},
        ])

    rows = country_health(engine)
    assert [r["country"] for r in rows] == [
        "United Kingdom", "India", "Egypt", "United States"]
    by_country = {r["country"]: r for r in rows}
    assert by_country["Egypt"]["modelled_only"] is True
    assert by_country["India"]["source_names"] == [
        "GloFAS modelled discharge (Open-Meteo)"]
    us = by_country["United States"]
    assert us["status"] == "warning"          # timeout != empty country
    assert us["stations"] == 1 and us["readings"] == 2
    assert us["latest_reading_ts"] == NOW.isoformat()
    assert "last good data" in us["message"].lower()
    assert "retrying automatically" in us["message"].lower()


def test_sample_country_reconciliation_is_55():
    root = Path(__file__).resolve().parent.parent
    manifest = json.loads((root / "sample_data/manifest.json").read_text())
    sample = json.loads((root / "sample_data/global_sample.json").read_text())
    countries = {s["country"] for s in sample["stations"]} | {"United Kingdom"}
    assert manifest["countries_incl_uk"] == 55
    assert len(countries) == 55
    modelled_countries = {s["country"] for s in sample["stations"]
                          if s["source"] == "omf"}
    assert len(modelled_countries) >= 40
    assert {"India", "Egypt", "Nigeria", "France"} <= modelled_countries


def test_forced_us_timeout_keeps_gauges_and_health_counts(tmp_path, monkeypatch):
    engine = _engine(tmp_path)
    with engine.begin() as conn:
        conn.execute(insert(db.stations), [
            _station("us:07010000", "United States", "North America", "us")])
        conn.execute(insert(db.readings), [
            {"station_id": "us:07010000", "ts": NOW, "level_m": 3.0,
             "flow_cms": 100.0}])
    from pipeline.lake import LocalLake
    runner = Runner(engine=engine, lake=LocalLake(tmp_path / "lake"))
    failed = sources.SourceResult("us", "United States", "North America")
    failed.error = ("United States: the source took too long to answer "
                    "(timeout). Last good data kept.")
    bundle = {
        "stations": [], "readings_by_station": {}, "weather": {},
        "fetched_at": NOW, "is_sample": False, "bronze_rows": 0,
        "source_results": [failed], "timings": {},
    }
    result = runner.process_bundle(bundle, run_id=99, engine_name="pandas")
    assert result["gold"] == 1
    rows = country_health(engine)
    assert len(rows) == 1
    assert rows[0]["stations"] == 1 and rows[0]["readings"] == 1
    assert rows[0]["status"] == "warning"
    with engine.connect() as conn:
        health = conn.execute(select(db.source_health)).first()._mapping
    assert health["stations"] == 1 and health["readings"] == 1
    assert health["latest_reading_ts"] is not None


def test_usgs_chunked_exact_window_and_partial_timeout(monkeypatch):
    calls = []

    def fake_fetch_json(url, params=None, timeout=None, retries=None):
        calls.append((url, params, timeout, retries))
        if "07010000" in params["sites"]:
            raise FetchError("the source took too long to answer (timeout)")
        site = params["sites"].split(",")[0]
        return {"value": {"timeSeries": [{
            "sourceInfo": {
                "siteName": "TEST RIVER AT TOWN",
                "siteCode": [{"value": site}],
                "geoLocation": {"geogLocation": {"latitude": 1, "longitude": 2}},
            },
            "variable": {"variableCode": [{"value": "00065"}],
                         "unit": {"unitCode": "ft"}},
            "values": [{"value": [{"value": "10",
                                    "dateTime": "2026-12-27T00:00:00.000Z"}]}],
        }]}}

    monkeypatch.setattr(sources, "fetch_json", fake_fetch_json)
    result = sources.fetch_us(NOW - dt.timedelta(minutes=30), 12)
    assert result.stations and result.warning
    assert all(call[1]["startDT"].endswith("Z") for call in calls)
    assert all("period" not in call[1] for call in calls)
    assert all(call[2] <= 12 and call[3] == 1 for call in calls)
    # 12 sites in chunks of 2; the failing chunk retries once on the
    # alternate USGS host, so 6 chunks + 1 retry = 7 calls.
    assert len(calls) == 7
    assert any("nwis.waterservices" in call[0] for call in calls)


def test_default_interval_is_three_minutes(monkeypatch):
    monkeypatch.delenv("FETCH_INTERVAL_MINUTES", raising=False)
    monkeypatch.delenv("SCHEDULER_INTERVAL_SECONDS", raising=False)
    config = Config()
    assert config.fetch_interval_minutes == 3
    assert config.scheduler_interval == 180
    dag = (Path(__file__).resolve().parent.parent
           / "airflow/dags/floodwatch_dag.py").read_text()
    assert 'schedule="*/3 * * * *"' in dag
    assert "max_active_runs=1" in dag


def test_scheduler_skips_ticks_instead_of_overlapping():
    active = 0
    max_active = 0
    lock = threading.Lock()

    class SlowRunner:
        def run_all(self, trigger):
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            time.sleep(0.55)
            with lock:
                active -= 1
            return {"run_id": 1, "status": "success", "stations": 1,
                    "silver": 1, "duration_seconds": 0.55}

    sched = Scheduler(lambda: SlowRunner(), interval_seconds=0.2,
                      first_delay_seconds=0)
    sched.start()
    time.sleep(1.25)
    sched.stop()
    state = sched.state()
    assert max_active == 1
    assert state["skipped_ticks"] >= 1
    assert state["last_duration_seconds"] == 0.55
    assert "never overlap" in state["last_skip_message"]


def test_weather_is_batched_not_one_request_per_cell(tmp_path, monkeypatch):
    calls = []

    def fake_batch(cells, past_days=1):
        calls.append((len(cells), past_days))
        return [{"hourly": {"time": ["2026-12-27T00:00"],
                             "precipitation": [1.0],
                             "temperature_2m": [10.0]}} for _ in cells]

    monkeypatch.setattr(ingest, "openmeteo_weather_batch", fake_batch)
    engine = _engine(tmp_path)
    from pipeline.lake import LocalLake
    runner = Runner(engine=engine, lake=LocalLake(tmp_path / "lake"))
    cells = {f"{i}.0,2.0": (float(i), 2.0) for i in range(120)}
    weather, bronze, _metas, warning = runner._fetch_weather_cells(
        cells, past_days=1, fetched_at=NOW)
    assert len(weather) == 120 and bronze == 120 and warning == ""
    assert [n for n, _days in calls] == [50, 50, 20]


def test_unchanged_rows_are_not_rewritten(tmp_path):
    engine = _engine(tmp_path)
    from pipeline.lake import LocalLake
    runner = Runner(engine=engine, lake=LocalLake(tmp_path / "lake"))
    station = _station("us:1", "United States", "North America", "us")
    bundle = {
        "stations": [dict(station)],
        "readings_by_station": {"us:1": [
            {"dateTime": NOW.isoformat().replace("+00:00", "Z"),
             "value": 3.0, "flow_cms": 100.0}]},
        "weather": {}, "fetched_at": NOW, "is_sample": False,
        "bronze_rows": 1, "source_results": [], "timings": {},
    }
    first = runner.process_bundle(bundle, run_id=1, engine_name="pandas")
    second = runner.process_bundle(bundle, run_id=2, engine_name="pandas")
    assert first["changed"]["readings"] == 1
    assert second["changed"] == {"stations": 0, "readings": 0, "weather": 0}
    assert second["silver"] == 1  # reconciliation still counts fetched silver


def test_source_deadline_bounds_a_slow_source(tmp_path, monkeypatch):
    engine = _engine(tmp_path)
    from pipeline.lake import LocalLake
    runner = Runner(engine=engine, lake=LocalLake(tmp_path / "lake"))
    monkeypatch.setattr(CONFIG, "sources", "us,ea")
    monkeypatch.setattr(CONFIG, "source_deadline_seconds", 1)
    monkeypatch.setattr(CONFIG, "weather_refresh_minutes", 10_000)

    def slow_us(since, limit):
        time.sleep(2)
        return sources.SourceResult("us", "United States", "North America")

    def fast_ea(since, known, limit, station_since=None, known_metadata=None):
        result = sources.SourceResult("ea", "United Kingdom", "Europe")
        result.stations = [_station("ea:1", "United Kingdom", "Europe", "ea")]
        result.readings = {"ea:1": []}
        return result

    monkeypatch.setitem(sources.FETCHERS, "us", slow_us)
    monkeypatch.setattr(sources, "fetch_ea", fast_ea)
    started = time.perf_counter()
    bundle = runner.fetch_live()
    elapsed = time.perf_counter() - started
    by_key = {r.key: r for r in bundle["source_results"]}
    assert elapsed < 1.8
    assert by_key["ea"].ok
    assert not by_key["us"].ok and "timeout" in by_key["us"].error
