"""Rectification tests: new continent adapters (from real captured
payload shapes), warning/danger status, discharge handling, and
pipeline-start guards (double-start, plain-words errors)."""
import datetime as dt
import threading
import time

from pipeline import sources, transform
from pipeline.scheduler import Scheduler


# ------------------------------------------------------------------ parsers
def test_thaiwater_graph_bangkok_to_utc_and_nulls_dropped():
    payload = {"data": {"graph_data": [
        {"datetime": "2026-12-27 11:00", "value": 16.5, "discharge": 120.0},
        {"datetime": "2026-12-28 11:00", "value": None, "discharge": None},
    ]}}
    items = sources.parse_thaiwater_graph(payload)
    assert items == [{"dateTime": "2026-12-27T04:00:00Z", "value": 16.5,
                      "flow_cms": 120.0}]


def test_imgw_warning_alarm_cm_to_m():
    payload = [{"id_stacji": "1", "stacja": "Warszawa", "rzeka": "Wisła",
                "lat": "52.2", "lon": "21.0", "stan_wody": "250",
                "stan_ostrzegawczy": "400", "stan_alarmowy": "500",
                "przeplyw": "300.5", "kilometr_biegu_rzeki": "10"}]
    chosen = sources.parse_imgw(payload, 5)
    assert len(chosen) == 1 and chosen[0]["rzeka"] == "Wisła"


def test_chmi_meta_and_data_cm_to_m():
    meta = {"data": {"data": {
        "header": "objID,DBC,STATION_NAME,STREAM_NAME,GEOGR1,GEOGR2,SPA1H,SPA3H",
        "values": [["0-203-1-001000", "001000", "Špindlerův Mlýn", "Labe",
                    50.72, 15.59, 165, 220]]}}}
    chosen = sources.parse_chmi_meta(meta, 5)
    assert chosen[0]["STREAM_NAME"] == "Labe"
    data = {"objList": [{"tsList": [
        {"tsConID": "H", "unit": "CM", "tsData": [
            {"dt": "2026-12-27T00:00:00Z", "value": 106},
            {"dt": "2026-12-29T00:00:00Z", "value": None}]},
        {"tsConID": "Q", "unit": "M3_S", "tsData": [
            {"dt": "2026-12-27T00:00:00Z", "value": 3.2}]},
    ]}]}
    items = sources.parse_chmi_data(data)
    assert items == [{"dateTime": "2026-12-27T00:00:00Z", "value": 1.06,
                      "flow_cms": 3.2}]


def test_syke_ddmmss_coords():
    assert abs(sources._ddmmss("622536") - (62 + 25 / 60 + 36 / 3600)) < 1e-9
    assert sources._ddmmss("") is None


def test_smhi_discharge_parse():
    payload = {"value": [{"date": 1798351200000, "value": "36.4"},
                         {"date": None, "value": "1"}]}
    items = sources.parse_smhi_data(payload)
    assert len(items) == 1 and items[0]["value"] == 36.4
    assert items[0]["flow_cms"] == 36.4


def test_hilltop_stage_mm_and_auckland_time():
    xml = ('<Hilltop><Measurement><Data>'
           '<E><T>2026-12-27T19:10:00</T><I1>626</I1></E>'
           '</Data></Measurement></Hilltop>')
    items = sources.parse_hilltop_data(xml)
    # NZDT is UTC+13 in December
    assert items == [{"dateTime": "2026-12-27T06:10:00Z", "value": 0.626,
                      "flow_cms": None}]


def test_openmeteo_flood_modelled_only_past_days():
    site = ("Nile at Cairo", "Nile", "Egypt", "Africa", 29.94, 31.24,
            "Africa/Cairo")
    payload = [{"daily": {"time": ["2026-12-26", "2026-12-27", "2026-12-28"],
                          "river_discharge": [900.0, 950.0, 999.0]}}]
    stations, readings = sources.parse_openmeteo_flood(
        payload, [site], dt.date(2026, 12, 27))
    assert stations[0]["value_kind"] == "discharge"
    assert stations[0]["continent"] == "Africa"
    assert "modelled" in stations[0]["reference_label"].lower()
    assert [i["value"] for i in readings[stations[0]["station_id"]]] == [900.0, 950.0]


def test_modelled_rivers_cover_all_inhabited_continents():
    continents = {s[3] for s in sources.MODELLED_RIVERS}
    assert continents == {"Asia", "Africa", "Europe", "North America",
                          "South America", "Oceania"}


# ------------------------------------------------------------------- status
def test_status_warning_danger():
    assert transform.station_status(5.2, None, 0.0, warning=4.0, danger=5.0) == "extreme"
    assert transform.station_status(4.2, None, 0.0, warning=4.0, danger=5.0) == "above_typical"
    assert transform.station_status(3.0, None, 0.0, warning=4.0, danger=5.0) == "normal"


def test_discharge_spike_is_relative_not_metres():
    items = [{"dateTime": f"2026-12-27T0{i}:00:00Z", "value": v, "flow_cms": v}
             for i, v in enumerate([1000.0, 1010.0, 9000.0, 1005.0, 1002.0])]
    frame, quar = transform.clean_readings(items, "omf:x", None,
                                           value_kind="discharge")
    assert len(frame) == 4
    assert quar and quar[0]["reason"] == "spike_glitch"
    # a genuine flood rise in discharge is not quarantined as impossible
    items2 = [{"dateTime": f"2026-12-27T0{i}:00:00Z", "value": v, "flow_cms": v}
              for i, v in enumerate([100.0, 500.0, 2000.0, 8000.0])]
    frame2, quar2 = transform.clean_readings(items2, "omf:y", None,
                                             value_kind="discharge")
    assert len(frame2) == 4 and not quar2


# ------------------------------------------------------------ start guards
def test_scheduler_double_trigger_starts_once():
    started = []
    gate = threading.Event()

    class SlowRunner:
        def run_all(self, trigger):
            started.append(trigger)
            gate.wait(timeout=5)
            return {"run_id": 1, "status": "success", "stations": 3,
                    "silver": 10, "bronze": 10, "quarantine": 0,
                    "gold": 3, "verdict": "pass"}

    sched = Scheduler(lambda: SlowRunner(), interval_seconds=3600,
                      first_delay_seconds=3600)
    assert sched.trigger_now() is True
    assert sched.trigger_now() is False  # double-click: plain no-op
    assert sched.trigger_now() is False
    time.sleep(0.3)
    assert sched.state()["running_now"] is True
    gate.set()
    for _ in range(50):
        if not sched.state()["running_now"]:
            break
        time.sleep(0.1)
    assert started == ["dashboard"]
    assert sched.state()["last_error"] == ""
    assert "3 gauges" in sched.state()["last_message"]


def test_scheduler_failure_is_plain_words():
    class BadRunner:
        def run_all(self, trigger):
            raise RuntimeError("psycopg2.OperationalError: FATAL: boom 0x1234")

    sched = Scheduler(lambda: BadRunner(), interval_seconds=3600,
                      first_delay_seconds=3600)
    assert sched.trigger_now() is True
    for _ in range(50):
        if sched.state()["last_error"]:
            break
        time.sleep(0.1)
    err = sched.state()["last_error"]
    assert "psycopg2" not in err and "Traceback" not in err
    assert "last good data" in err


def test_alert_refire_same_day_after_resolve_does_not_crash(tmp_path):
    """Regression: alert clears, then refires the same day. The old
    code inserted a duplicate dedupe_key and failed the whole run."""
    import os
    os.environ["DATABASE_URL"] = f"sqlite:///{tmp_path}/alerts.db"
    from app import db as app_db
    from pipeline import alerts as alerts_mod
    eng = app_db.get_engine(f"sqlite:///{tmp_path}/alerts.db")
    app_db.init_db(eng)
    now = dt.datetime.now(dt.timezone.utc)
    alert = [{"station_id": "x:1", "rule": "rapid_rise", "severity": "warning",
              "message": "rising", "value": 0.3, "threshold": 0.1,
              "dedupe_key": f"x:1|rapid_rise|{now:%Y-%m-%d}"}]
    assert alerts_mod.persist_alerts(eng, alert, now)["created"] == 1
    assert alerts_mod.persist_alerts(eng, [], now)["resolved"] == 1
    again = alerts_mod.persist_alerts(eng, alert, now)  # must not raise
    assert again["refreshed"] == 1
