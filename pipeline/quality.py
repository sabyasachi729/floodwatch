"""Data-quality checks per run + plain-words verdict."""
from __future__ import annotations

import datetime as dt
from typing import Any

import pandas as pd

from app.config import CONFIG


def run_quality_checks(
    stations_df: pd.DataFrame,
    readings_df: pd.DataFrame,
    weather_df: pd.DataFrame,
    quarantine_count: int,
    bronze_rows: int,
    reference_ts: dt.datetime,
    total_readings: int | None = None,
    total_weather: int | None = None,
) -> tuple[list[dict[str, Any]], str]:
    checks: list[dict[str, Any]] = []

    def add(name: str, status: str, detail: str, value: float | None = None) -> None:
        checks.append({"check_name": name, "status": status, "detail": detail, "value": value})

    n_stations = 0 if stations_df is None else len(stations_df)
    n_readings = total_readings if total_readings is not None else (
        0 if readings_df is None else len(readings_df))
    add("stations_present", "pass" if n_stations else "fail",
        f"{n_stations} stations in warehouse", float(n_stations))
    add("readings_present", "pass" if n_readings else "fail",
        f"{n_readings} clean readings in warehouse", float(n_readings))

    # Quarantine rate
    total_seen = bronze_rows if bronze_rows else n_readings + quarantine_count
    rate = (quarantine_count / total_seen * 100.0) if total_seen else 0.0
    add("quarantine_rate", "pass" if rate < 5 else ("warn" if rate < 20 else "fail"),
        f"{quarantine_count} rows quarantined ({rate:.2f}% of rows seen)", rate)

    # Freshness / staleness per station, judged against each
    # agency's own publish pace: a daily source (Finland, modelled
    # discharge) at 9-60h is normal and must not warn; a 15-minute
    # gauge silent past its threshold genuinely is old.
    from pipeline.sources import SOURCE_META
    source_by_station = {}
    if stations_df is not None and not stations_df.empty \
            and "source" in stations_df.columns:
        source_by_station = dict(zip(stations_df["station_id"],
                                     stations_df["source"]))
    stale = 0
    with_data = 0
    if readings_df is not None and not readings_df.empty:
        latest = readings_df.groupby("station_id")["ts"].max()
        with_data = len(latest)
        for sid, ts in latest.items():
            meta = SOURCE_META.get(source_by_station.get(sid, ""), {})
            stale_after = float(meta.get("stale_after_hours")
                                or CONFIG.stale_hours)
            cutoff = reference_ts - dt.timedelta(hours=stale_after)
            if pd.Timestamp(ts) < pd.Timestamp(cutoff):
                stale += 1
    add("station_freshness",
        "pass" if stale == 0 else ("warn" if with_data and stale / with_data < 0.5 else "fail"),
        f"{stale} of {with_data} stations older than their agency's "
        "normal publish pace",
        float(stale))

    # Duplicate timestamps in silver (should be zero by construction)
    dupes = 0
    if readings_df is not None and not readings_df.empty:
        dupes = int(readings_df.duplicated(subset=["station_id", "ts"]).sum())
    add("duplicate_timestamps", "pass" if dupes == 0 else "fail",
        f"{dupes} duplicate station/timestamp rows in clean data", float(dupes))

    # Null levels
    nulls = 0
    if readings_df is not None and not readings_df.empty:
        nulls = int(readings_df["level_m"].isna().sum())
    add("null_levels", "pass" if nulls == 0 else "fail",
        f"{nulls} clean readings missing a level", float(nulls))

    # Stuck sensors: identical level for >= 96 consecutive recent
    # readings (24h at 15-minute cadence). Only the recent tail is
    # relevant; scanning all history every 3 minutes gets slower
    # forever and would keep warning about long-resolved sensors.
    stuck: list[str] = []
    if readings_df is not None and not readings_df.empty:
        for sid, group in readings_df.sort_values("ts").groupby("station_id"):
            # Daily/snapshot sources repeat values by design; the
            # stuck-sensor idea only applies to sub-daily gauges.
            if source_by_station.get(sid) in ("fi", "omf", "pl"):
                continue
            vals = group["level_m"].to_numpy()[-192:]
            run = 1
            worst = 1
            for i in range(1, len(vals)):
                run = run + 1 if vals[i] == vals[i - 1] else 1
                worst = max(worst, run)
            if worst >= 96:
                stuck.append(str(sid))
    add("stuck_sensors", "pass" if not stuck else "warn",
        ("no stuck sensors" if not stuck else
         f"{len(stuck)} station(s) reporting an identical level for 24h+: {', '.join(stuck[:5])}"),
        float(len(stuck)))

    # Weather coverage (frame may be a recent window; total is exact)
    n_weather = total_weather if total_weather is not None else (
        0 if weather_df is None else len(weather_df))
    add("weather_present", "pass" if n_weather else "warn",
        f"{n_weather} hourly weather rows (rainfall/temperature)", float(n_weather))

    statuses = {c["status"] for c in checks}
    verdict = "fail" if "fail" in statuses else ("warn" if "warn" in statuses else "pass")
    return checks, verdict
