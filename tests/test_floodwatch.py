"""FloodWatch tests: transforms, glitch/quarantine, idempotency, quality,
alerts, API, engine honesty. Fixtures are small slices shaped like the
real EA/Open-Meteo payloads (values hand-built for rule testing)."""
from __future__ import annotations

import datetime as dt
import os
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.setdefault("DATABASE_URL", "sqlite://")

from app import db  # noqa: E402
from pipeline import alerts as alerts_mod  # noqa: E402
from pipeline import quality as quality_mod  # noqa: E402
from pipeline import transform  # noqa: E402
from pipeline.runner import Runner, choose_engine  # noqa: E402

BASE = dt.datetime(2026, 12, 20, tzinfo=dt.timezone.utc)


def items(values, start=BASE, step_min=15):
    return [{"dateTime": (start + dt.timedelta(minutes=step_min * i)).isoformat()
             .replace("+00:00", "Z"), "value": v} for i, v in enumerate(values)]


def test_clean_readings_happy_path():
    frame, quar = transform.clean_readings(items([0.10, 0.11, 0.12, 0.13]), "S1", 0.42)
    assert len(frame) == 4 and quar == []
    assert frame["level_m"].tolist() == [0.10, 0.11, 0.12, 0.13]


def test_quarantine_glitches_and_bad_rows():
    raw = items([0.10, 0.11, 1.50, 0.12, None, -9.0, 99.0])
    raw.append({"dateTime": "not-a-date", "value": 0.2})
    raw.append(items([0.13])[0])  # duplicate timestamp of first row time? no: same as BASE
    frame, quar = transform.clean_readings(raw, "S1", 0.42)
    reasons = sorted(q["reason"] for q in quar)
    assert "spike_glitch" in reasons
    assert "missing_value" in reasons
    assert "impossible_level" in reasons
    assert "bad_timestamp" in reasons
    assert "duplicate_timestamp" in reasons
    assert 1.50 not in frame["level_m"].tolist()
    assert frame["level_m"].max() < 1.0


def test_name_standardisation_list_label():
    rec = transform.station_record({
        "stationReference": "X1", "label": ["River A", "at Town"],
        "riverName": "  River   A ", "catchmentName": "Catch",
        "lat": "51.5", "long": -0.1,
        "stageScale": {"typicalRangeHigh": 1.2, "typicalRangeLow": 0.2,
                       "maxOnRecord": {"value": 2.0}, "datum": 10.0},
    })
    assert rec["name"] == "River A, at Town"
    assert rec["river"] == "River A"
    assert rec["typical_high_m"] == 1.2 and rec["lat"] == 51.5


def test_rise_rate_and_status():
    frame, _ = transform.clean_readings(
        items([0.10 + 0.05 * i for i in range(25)]), "S1", 2.0)  # +0.2 m/h
    rise = transform.rise_rate_m_per_h(frame)
    assert rise == pytest.approx(0.2, abs=0.01)
    assert transform.station_status(0.5, 2.0, rise) == "rising_fast"
    assert transform.station_status(2.5, 2.0, 0.0) == "above_typical"
    assert transform.station_status(1.95, 2.0, 0.0, max_on_record=2.0) == "extreme"
    assert transform.station_status(0.5, 2.0, 0.0) == "normal"


def test_weather_cleaning():
    payload = {"hourly": {"time": ["2026-12-20T00:00", "2026-12-20T01:00"],
                          "precipitation": [1.5, None],
                          "temperature_2m": [8.0, 7.5]}}
    frame = transform.clean_weather(payload, "51.5,-0.1", 51.5, -0.1)
    assert len(frame) == 2
    assert frame.iloc[0]["precipitation_mm"] == 1.5
    assert pd.isna(frame.iloc[1]["precipitation_mm"])


def _bundle(values, typical=0.42):
    detail = {
        "stationReference": "S1", "label": "Test Gauge", "riverName": "River Test",
        "catchmentName": "Test Catchment", "town": "Testtown",
        "eaRegionName": "Test Region", "lat": 51.5, "long": -0.1,
        "stageScale": {"typicalRangeHigh": typical, "typicalRangeLow": 0.05,
                       "maxOnRecord": {"value": typical * 2}, "datum": 10.0},
        "measures": [{"@id": "http://x/id/measures/S1-level-stage-i-15_min-mASD",
                      "parameter": "level", "qualifier": "Stage"}],
    }
    return {
        "details": [detail],
        "readings": {"S1-level-stage-i-15_min-mASD": {"items": items(values)}},
        "weather": {"51.5,-0.1": {"lat": 51.5, "long": -0.1, "payload": {
            "hourly": {"time": [(BASE + dt.timedelta(hours=i)).isoformat()
                                for i in range(48)],
                       "precipitation": [0.5] * 48,
                       "temperature_2m": [8.0] * 48}}}},
        "fetched_at": BASE, "is_sample": True, "bronze_rows": len(values) + 48,
    }


@pytest.fixture()
def runner(tmp_path, monkeypatch):
    from app.config import CONFIG
    monkeypatch.setattr(CONFIG, "lake_local_dir", tmp_path / "lake")
    engine = db.init_db(db.create_engine(f"sqlite:///{tmp_path}/test.db"))
    from pipeline.lake import LocalLake
    return Runner(engine=engine, lake=LocalLake(tmp_path / "lake"))


def test_pipeline_idempotent(runner):
    bundle = _bundle([0.10 + 0.001 * i for i in range(96)])
    first = runner.process_bundle(bundle, run_id=1, engine_name="pandas")
    counts1 = runner.status()
    second = runner.process_bundle(bundle, run_id=2, engine_name="pandas")
    counts2 = runner.status()
    assert first["silver"] == 96 and second["silver"] == 96
    assert counts1["readings"] == counts2["readings"] == 96
    assert counts1["stations"] == counts2["stations"] == 1


def test_alerts_fire_and_dedupe(runner):
    # Rapid rise through typical high
    bundle = _bundle([0.10 + 0.05 * i for i in range(25)], typical=0.42)
    result = runner.process_bundle(bundle, run_id=1, engine_name="pandas")
    assert result["alerts"]["created"] >= 2  # above typical + rapid rise
    again = runner.process_bundle(bundle, run_id=2, engine_name="pandas")
    assert again["alerts"]["created"] == 0  # deduped, no spam
    assert again["alerts"]["refreshed"] >= 2


def test_alerts_quiet_on_flat(runner):
    bundle = _bundle([0.10] * 96, typical=0.42)
    result = runner.process_bundle(bundle, run_id=1, engine_name="pandas")
    assert result["alerts"]["created"] == 0


def test_quality_checks_and_verdict():
    stations = pd.DataFrame([{"station_id": "S1"}])
    frame, _ = transform.clean_readings(items([0.1] * 10), "S1", 0.42)
    checks, verdict = quality_mod.run_quality_checks(
        stations, frame, pd.DataFrame(), 0, 10, BASE + dt.timedelta(hours=3))
    names = {c["check_name"] for c in checks}
    assert {"stations_present", "readings_present", "quarantine_rate",
            "station_freshness", "duplicate_timestamps", "stuck_sensors"} <= names
    assert verdict in ("pass", "warn")


def test_engine_honesty():
    name, note = choose_engine()
    assert name in ("pandas", "spark")
    if name == "pandas":
        assert "local" in note  # never claims Spark ran when it did not


def test_spark_jobs_module_structure():
    """PySpark job logic exists and shares rule constants with local engine.
    (Spark itself needs Java; equivalence run is reported separately.)"""
    import pipeline.spark_jobs as spark_jobs
    assert spark_jobs.MIN_PLAUSIBLE_LEVEL_M == transform.MIN_PLAUSIBLE_LEVEL_M
    assert callable(spark_jobs.clean_readings_spark)
    assert callable(spark_jobs.station_current_spark)
    ok, reason = spark_jobs.spark_available()
    assert isinstance(ok, bool) and reason


def test_api_endpoints(runner, monkeypatch):
    runner.process_bundle(_bundle([0.10 + 0.001 * i for i in range(96)]),
                          run_id=1, engine_name="pandas")
    import app.main as main
    monkeypatch.setattr(main, "_engine", lambda: runner.db)
    from fastapi.testclient import TestClient
    client = TestClient(main.app, raise_server_exceptions=False)
    ov = client.get("/api/overview").json()
    assert ov["stations"] == 1 and ov["readings"] == 96
    assert "not an official warning system" in ov["safety_note"]
    st = client.get("/api/stations").json()
    assert st[0]["name"] == "Test Gauge"
    detail = client.get("/api/stations/S1").json()
    assert len(detail["series"]) == 96 and len(detail["rain"]) == 48
    pl = client.get("/api/pipeline").json()
    assert pl["counts"]["readings"] == 96
