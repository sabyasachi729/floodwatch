"""Transformation layer: bronze payloads -> silver (clean) -> gold (marts).

The same rules are implemented twice, honestly:
- this module: lightweight local engine (pandas/pyarrow), runs anywhere;
- pipeline/spark_jobs.py: genuine PySpark jobs for when Java + PySpark
  are installed. The runner picks by config and records the engine used.
Rule constants live here and are imported by the Spark jobs so both
engines apply identical thresholds.
"""
from __future__ import annotations

import datetime as dt
import re
from typing import Any

import pandas as pd

from app.config import CONFIG

# Shared rule constants (Spark jobs import these too)
MIN_PLAUSIBLE_LEVEL_M = -10.0
MAX_LEVEL_MULTIPLE_OF_TYPICAL_HIGH = 4.0
MAX_LEVEL_HEADROOM_M = 2.0


def clean_text(value: Any) -> str:
    """Standardise a name field: lists collapse, whitespace trimmed."""
    if value is None:
        return ""
    if isinstance(value, list):
        value = ", ".join(str(v) for v in value if v)
    return re.sub(r"\s+", " ", str(value)).strip()


def parse_ts(value: Any) -> dt.datetime | None:
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        ts = value
    else:
        try:
            ts = dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=dt.timezone.utc)
    return ts.astimezone(dt.timezone.utc)


def station_record(detail: dict[str, Any]) -> dict[str, Any]:
    """Standardise one EA station detail payload into a silver station row."""
    ss = detail.get("stageScale") or {}
    max_rec = (ss.get("maxOnRecord") or {}).get("value")
    measures = detail.get("measures") or []
    if isinstance(measures, dict):
        measures = [measures]
    levels = [m for m in measures if m.get("parameter") == "level"]
    reporting = [m for m in levels if m.get("latestReading")]
    stage = [m for m in (reporting or levels) if m.get("qualifier") == "Stage"]
    measure = (stage or reporting or levels or [{}])[0]
    measure_id = str(measure.get("@id", "")).rstrip("/").split("/")[-1]
    return {
        "station_id": clean_text(detail.get("stationReference") or detail.get("notation")),
        "name": clean_text(detail.get("label")),
        "river": clean_text(detail.get("riverName")),
        "catchment": clean_text(detail.get("catchmentName")),
        "town": clean_text(detail.get("town")),
        "region": clean_text(detail.get("eaRegionName") or detail.get("eaAreaName")),
        "lat": _num(detail.get("lat")),
        "lon": _num(detail.get("long")),
        "typical_low_m": _num(ss.get("typicalRangeLow")),
        "typical_high_m": _num(ss.get("typicalRangeHigh")),
        "max_on_record_m": _num(max_rec),
        "datum_m": _num(ss.get("datum")),
        "source": "ea",
        "country": "United Kingdom",
        "continent": "Europe",
        "timezone": "Europe/London",
        "reference_label": "Typical-range high (UK Environment Agency)",
        "warning_m": None,
        "danger_m": None,
        "attribution": "UK Environment Agency flood-monitoring API",
        "value_kind": "level", "measure_id": measure_id,
        "name_original": "",
    }


def _num(value: Any) -> float | None:
    try:
        if value is None or value == "":
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def clean_readings(
    raw_items: list[dict[str, Any]],
    station_id: str,
    typical_high_m: float | None,
    spike_jump_m: float | None = None,
    source: str = "ea_readings",
    value_kind: str = "level",
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Clean raw reading items for one station.

    Returns (silver frame [station_id, ts, level_m], quarantine records).
    Rules: bad timestamp / missing value / impossible level / duplicate
    timestamp / single-point spike glitch are quarantined with reasons.
    """
    spike = CONFIG.spike_jump_m if spike_jump_m is None else spike_jump_m
    max_plausible = None
    if typical_high_m is not None:
        max_plausible = typical_high_m * MAX_LEVEL_MULTIPLE_OF_TYPICAL_HIGH + MAX_LEVEL_HEADROOM_M

    quarantine: list[dict[str, Any]] = []
    rows: list[dict[str, Any]] = []
    seen_ts: set[dt.datetime] = set()

    parsed: list[tuple[dt.datetime, float, dict[str, Any]]] = []
    for item in raw_items:
        ts = parse_ts(item.get("dateTime"))
        value = _num(item.get("value"))
        if ts is None:
            quarantine.append(_q(station_id, item, "bad_timestamp", source))
            continue
        if value is None:
            quarantine.append(_q(station_id, item, "missing_value", source))
            continue
        min_plausible = 0.0 if value_kind == "discharge" else MIN_PLAUSIBLE_LEVEL_M
        if value < min_plausible or (value_kind == "level"
                                     and max_plausible is not None
                                     and value > max_plausible):
            quarantine.append(_q(station_id, item, "impossible_level", source))
            continue
        if ts in seen_ts:
            quarantine.append(_q(station_id, item, "duplicate_timestamp", source))
            continue
        seen_ts.add(ts)
        parsed.append((ts, value, item))

    parsed.sort(key=lambda x: x[0])
    values = [v for _, v, _ in parsed]
    for i, (ts, value, item) in enumerate(parsed):
        # Single-point spike: far from neighbours on both sides, which agree.
        if 0 < i < len(parsed) - 1:
            prev_v, next_v = values[i - 1], values[i + 1]
            # Discharge spans orders of magnitude: spike = far in
            # relative terms, not absolute metres.
            jump = (max(50.0, 3.0 * max(prev_v, next_v))
                    if value_kind == "discharge" else spike)
            if (
                abs(value - prev_v) > jump
                and abs(value - next_v) > jump
                and abs(next_v - prev_v) <= jump
            ):
                quarantine.append(_q(station_id, item, "spike_glitch", source))
                continue
        rows.append({"station_id": station_id, "ts": ts, "level_m": value,
                     "flow_cms": _num(item.get("flow_cms"))})

    frame = pd.DataFrame(rows, columns=["station_id", "ts", "level_m", "flow_cms"])
    return frame, quarantine


def _q(station_id: str, item: dict[str, Any], reason: str,
       source: str = "ea_readings") -> dict[str, Any]:
    return {
        "source": source,
        "station_id": station_id,
        "ts_raw": str(item.get("dateTime", "")),
        "reason": reason,
        "payload": str(item)[:1000],
    }


def clean_weather(payload: dict[str, Any], cell: str, lat: float, lon: float) -> pd.DataFrame:
    hourly = (payload or {}).get("hourly") or {}
    times = hourly.get("time") or []
    precip = hourly.get("precipitation") or []
    temps = hourly.get("temperature_2m") or []
    rows = []
    for i, t in enumerate(times):
        ts = parse_ts(t)
        if ts is None:
            continue
        rows.append({
            "cell_key": cell,
            "ts": ts,
            "precipitation_mm": _num(precip[i]) if i < len(precip) else None,
            "temperature_c": _num(temps[i]) if i < len(temps) else None,
            "lat": lat,
            "lon": lon,
        })
    frame = pd.DataFrame(
        rows, columns=["cell_key", "ts", "precipitation_mm", "temperature_c", "lat", "lon"]
    )
    if not frame.empty:
        frame = frame.drop_duplicates(subset=["cell_key", "ts"], keep="first")
    return frame


def rise_rate_m_per_h(frame: pd.DataFrame, hours: float = 6.0) -> float | None:
    """Least-squares slope of level over the last `hours` of readings."""
    if frame is None or len(frame) < 3:
        return None
    f = frame.sort_values("ts")
    latest = f["ts"].max()
    window = f[f["ts"] >= latest - pd.Timedelta(hours=hours)]
    if len(window) < 3:
        window = f.tail(min(len(f), 12))
    x = (window["ts"] - window["ts"].min()).dt.total_seconds().to_numpy() / 3600.0
    y = window["level_m"].to_numpy(dtype=float)
    if x.max() - x.min() < 0.5:
        return None
    x_mean, y_mean = x.mean(), y.mean()
    denom = float(((x - x_mean) ** 2).sum())
    if denom == 0:
        return None
    return float(((x - x_mean) * (y - y_mean)).sum() / denom)


def station_status(
    latest_level: float | None,
    typical_high: float | None,
    rise: float | None,
    max_on_record: float | None = None,
    warning: float | None = None,
    danger: float | None = None,
    value_kind: str = "level",
) -> str:
    """Plain status. typical_high is the agency's published typical-range
    high — NOT an official danger level; warning/danger are only used
    where the agency itself publishes them. Wording stays honest."""
    if latest_level is None:
        return "no_data"
    if danger is not None and latest_level >= danger:
        return "extreme"
    if max_on_record and latest_level >= 0.95 * max_on_record:
        return "extreme"
    if warning is not None and latest_level >= warning:
        return "above_typical"
    if typical_high is not None and latest_level > typical_high:
        return "above_typical"
    if value_kind == "level" and rise is not None \
            and rise >= CONFIG.rapid_rise_m_per_h:
        return "rising_fast"
    return "normal"


def build_station_current(
    stations_df: pd.DataFrame,
    readings_df: pd.DataFrame,
    weather_df: pd.DataFrame,
    station_cell: dict[str, str],
    computed_at: dt.datetime,
) -> pd.DataFrame:
    """Gold mart: one row per station with level, trend, rain, status."""
    rows: list[dict[str, Any]] = []
    rain_by_cell: dict[str, tuple[float, float]] = {}
    if weather_df is not None and not weather_df.empty:
        w = weather_df.copy()
        w["ts"] = pd.to_datetime(w["ts"], utc=True)
        ref = w["ts"].max()
        past = w[w["ts"] <= ref]
        for hours, index in ((24, 0), (72, 1)):
            sums = (past[past["ts"] > ref - pd.Timedelta(hours=hours)]
                    .groupby("cell_key")["precipitation_mm"].sum(min_count=0))
            for cell, value in sums.items():
                current = list(rain_by_cell.get(str(cell), (0.0, 0.0)))
                current[index] = float(value or 0.0)
                rain_by_cell[str(cell)] = (current[0], current[1])
    readings_by_station: dict[str, pd.DataFrame] = {}
    if readings_df is not None and not readings_df.empty:
        ordered = readings_df.sort_values(["station_id", "ts"])
        readings_by_station = {
            str(sid): group for sid, group in ordered.groupby("station_id", sort=False)}

    for _, st in stations_df.iterrows():
        sid = st["station_id"]
        sub = readings_by_station.get(str(sid), pd.DataFrame())
        typical_high = _num(st.get("typical_high_m"))
        max_rec = _num(st.get("max_on_record_m"))
        if sub.empty:
            rows.append({
                "station_id": sid, "latest_ts": None, "latest_level_m": None,
                "typical_high_m": typical_high, "pct_of_typical_high": None,
                "rise_m_per_h": None, "change_24h_m": None,
                "rain_24h_mm": None, "rain_72h_mm": None,
                "hours_to_typical_high": None, "status": "no_data",
                "latest_flow_cms": None,
                "computed_at": computed_at,
            })
            continue
        latest = sub.iloc[-1]
        latest_level = float(latest["level_m"])
        latest_ts = latest["ts"]
        rise = rise_rate_m_per_h(sub)
        day_ago = sub[sub["ts"] <= latest_ts - pd.Timedelta(hours=24)]
        change24 = float(latest_level - day_ago.iloc[-1]["level_m"]) if not day_ago.empty else None
        pct = (latest_level / typical_high * 100.0) if typical_high else None
        hours_to = None
        if typical_high is not None and rise and rise > 0 and latest_level < typical_high:
            hours_to = float((typical_high - latest_level) / rise)
        rain24, rain72 = rain_by_cell.get(station_cell.get(sid, ""), (None, None))
        rows.append({
            "station_id": sid,
            "latest_ts": latest_ts,
            "latest_level_m": latest_level,
            "typical_high_m": typical_high,
            "pct_of_typical_high": pct,
            "rise_m_per_h": rise,
            "change_24h_m": change24,
            "rain_24h_mm": rain24,
            "rain_72h_mm": rain72,
            "hours_to_typical_high": hours_to,
            "status": station_status(
                latest_level, typical_high, rise, max_rec,
                warning=_num(st.get("warning_m")),
                danger=_num(st.get("danger_m")),
                value_kind=str(st.get("value_kind") or "level")),
            "latest_flow_cms": (_num(latest.get("flow_cms"))
                                if "flow_cms" in sub.columns else None),
            "computed_at": computed_at,
        })
    return pd.DataFrame(rows)
