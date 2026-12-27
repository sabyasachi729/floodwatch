"""Everything checked every 3-minute cycle by default.

The user explicitly chose this over adaptive cadence: Australia,
Poland, Finland, modelled discharge and rainfall are attempted on
every cycle. SMART_CADENCE=true is the opt-in escape hatch.
"""
from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import pytest
from sqlalchemy import insert

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.setdefault("DATABASE_URL", "sqlite:////tmp/floodwatch-test.db")

from app import db  # noqa: E402
from app.config import CONFIG, Config  # noqa: E402
from app.country_health import country_health  # noqa: E402
from pipeline import ingest, sources  # noqa: E402
from pipeline import runner as runner_mod  # noqa: E402
from pipeline.ingest import FetchError  # noqa: E402
from pipeline.lake import LocalLake  # noqa: E402
from pipeline.runner import Runner  # noqa: E402
from pipeline.scheduler import Scheduler  # noqa: E402

NOW = dt.datetime.now(dt.timezone.utc)


def _station(key):
    meta = sources.SOURCE_META[key]
    country = "Egypt" if key == "omf" else meta["country"]
    continent = "Africa" if key == "omf" else meta["continent"]
    return {
        "station_id": f"{key}:1", "name": f"{key} gauge", "river": "River",
        "country": country, "continent": continent, "source": key,
        "value_kind": "discharge" if key == "omf" else "level",
        "lat": 1.0, "lon": 2.0, "timezone": "UTC", "updated_at": NOW,
    }


def _runner_with_recent_health(tmp_path, monkeypatch):
    """Warehouse where slow sources + weather were checked just now.

    Under the old adaptive cadence au/pl/fi/omf and weather would all
    be skipped this cycle; by default they must be checked anyway.
    """
    engine = db.init_db(db.get_engine(f"sqlite:///{tmp_path}/cycle.db"))
    keys = list(sources.SOURCE_META)  # all 14
    with engine.begin() as conn:
        conn.execute(insert(db.stations), [_station(k) for k in keys])
        conn.execute(insert(db.source_health), [{
            "run_id": 1, "source": k,
            "country": sources.SOURCE_META[k]["country"],
            "status": "ok", "stations": 1, "readings": 1,
            "latest_reading_ts": NOW, "message": "", "checked_at": NOW,
        } for k in keys])
        conn.execute(insert(db.weather), [{
            "cell_key": "1.0,2.0", "ts": NOW,
            "precipitation_mm": 0.0, "temperature_c": 10.0}])
        conn.execute(insert(db.raw_payloads), [{
            "source": "openmeteo", "fetched_at": NOW, "uri": "test",
            "row_count": 1, "byte_count": 1, "checksum": "x",
            "is_sample": False}])
    calls = []

    def fake_fetcher(key):
        def fetch(since, limit):
            calls.append(key)
            result = sources.SourceResult(
                key, sources.SOURCE_META[key]["country"],
                sources.SOURCE_META[key]["continent"])
            result.stations = [_station(key)]
            result.readings = {f"{key}:1": []}
            return result
        return fetch

    for key in sources.FETCHERS:
        monkeypatch.setitem(sources.FETCHERS, key, fake_fetcher(key))

    def fake_ea(since, known, limit, station_since=None, known_metadata=None):
        calls.append("ea")
        result = sources.SourceResult("ea", "United Kingdom", "Europe")
        result.stations = [_station("ea")]
        result.readings = {"ea:1": []}
        return result

    monkeypatch.setattr(sources, "fetch_ea", fake_ea)
    monkeypatch.setattr(runner_mod.time, "sleep", lambda _s: None)
    runner = Runner(engine=engine, lake=LocalLake(tmp_path / "lake"))
    weather_calls = []

    def fake_weather(cells, past_days, fetched_at):
        weather_calls.append((len(cells), past_days))
        return {}, 0, [], ""

    monkeypatch.setattr(runner, "_fetch_weather_cells", fake_weather)
    return runner, calls, weather_calls, keys


def test_smart_cadence_is_off_by_default_and_opt_in(monkeypatch):
    monkeypatch.delenv("SMART_CADENCE", raising=False)
    assert Config().smart_cadence is False
    monkeypatch.setenv("SMART_CADENCE", "true")
    assert Config().smart_cadence is True
    monkeypatch.setenv("SMART_CADENCE", "false")
    assert Config().smart_cadence is False
    state = Scheduler(lambda: None).state()
    assert state["check_everything_every_cycle"] is (
        not CONFIG.smart_cadence)
    assert state["weather_checked_every_cycle"] is (
        not CONFIG.smart_cadence)
    assert len(state["checked_sources"]) == 14


def test_everything_checked_every_cycle_by_default(tmp_path, monkeypatch):
    monkeypatch.setattr(CONFIG, "smart_cadence", False)
    runner, calls, weather_calls, keys = _runner_with_recent_health(
        tmp_path, monkeypatch)
    bundle = runner.fetch_live()
    assert sorted(calls) == sorted(keys)          # all 14 attempted
    assert sorted(bundle["checked_sources"]) == sorted(keys)
    assert bundle["weather_checked"] is True      # rainfall too
    assert weather_calls, "weather fetch was not attempted"
    assert bundle["smart_cadence"] is False
    for result in bundle["source_results"]:
        assert not result.skipped_reason, result.key
        assert result.checked_at is not None, result.key


def test_smart_cadence_opt_in_restores_slow_skips(tmp_path, monkeypatch):
    monkeypatch.setattr(CONFIG, "smart_cadence", True)
    runner, calls, weather_calls, _keys = _runner_with_recent_health(
        tmp_path, monkeypatch)
    bundle = runner.fetch_live()
    skipped = {r.key for r in bundle["source_results"] if r.skipped_reason}
    assert {"au", "pl", "fi", "omf"} <= skipped
    assert not ({"au", "pl", "fi", "omf"} & set(calls))
    assert "ea" in calls
    assert bundle["weather_checked"] is False
    assert not weather_calls


def test_last_checked_tracking_is_oldest_source_check(tmp_path):
    engine = db.init_db(db.get_engine(f"sqlite:///{tmp_path}/health.db"))
    older = NOW - dt.timedelta(minutes=3)
    with engine.begin() as conn:
        conn.execute(insert(db.stations), [
            _station("us"),
            {**_station("omf"), "country": "United States",
             "continent": "North America"}])
        conn.execute(insert(db.readings), [
            {"station_id": "us:1", "ts": NOW, "level_m": 1.0,
             "flow_cms": None},
            {"station_id": "omf:1", "ts": NOW, "level_m": 10.0,
             "flow_cms": 10.0}])
        conn.execute(insert(db.source_health), [
            {"run_id": 2, "source": "us", "country": "United States",
             "status": "ok", "stations": 1, "readings": 1,
             "latest_reading_ts": NOW, "message": "", "checked_at": NOW},
            {"run_id": 2, "source": "omf", "country": "Many (modelled)",
             "status": "ok", "stations": 1, "readings": 1,
             "latest_reading_ts": NOW, "message": "", "checked_at": older}])
    rows = country_health(engine, now=NOW)
    assert len(rows) == 1
    # Both sources must be proven checked: oldest check wins.
    assert rows[0]["last_checked_at"] == older.isoformat()
    by_key = {s["key"]: s for s in rows[0]["sources"]}
    assert by_key["us"]["last_checked_at"] == NOW.isoformat()
    assert by_key["omf"]["last_checked_at"] == older.isoformat()


class _Resp:
    def __init__(self, status, headers=None, payload=None):
        self.status_code = status
        self.headers = headers or {}
        self._payload = payload or {}

    def json(self):
        return self._payload


def test_rate_limit_long_retry_after_not_retried_in_cycle(monkeypatch):
    calls = []

    def fake_get(url, params, timeout):
        calls.append(url)
        return _Resp(429, {"Retry-After": "120"})

    monkeypatch.setattr(ingest, "_get", fake_get)
    monkeypatch.setattr(ingest.time, "sleep", lambda _s: None)
    with pytest.raises(FetchError, match="rate limit"):
        ingest.fetch_json("https://example.invalid/x", retries=3)
    assert len(calls) == 1  # honoured, not hammered; next cycle retries


def test_rate_limit_short_retry_after_waits_with_jitter(monkeypatch):
    responses = [_Resp(429, {"Retry-After": "2"}), _Resp(200, payload={"ok": 1})]
    waits = []
    monkeypatch.setattr(ingest, "_get", lambda *a: responses.pop(0))
    monkeypatch.setattr(ingest.time, "sleep", waits.append)
    assert ingest.fetch_json("https://example.invalid/x", retries=2) == {"ok": 1}
    assert len(waits) == 1 and 2.0 <= waits[0] <= 2.5
