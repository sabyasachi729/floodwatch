"""Early-warning alert rules over the gold mart. Deduplicated by
station + rule + day, resolved automatically when the condition clears.
Thresholds are honest: typical_high is the agency's published
typical-range high, not an official danger level."""
from __future__ import annotations

import datetime as dt
from typing import Any

import pandas as pd
from sqlalchemy import insert, select, update

from app import db
from app.config import CONFIG


def evaluate_alerts(current: pd.DataFrame, stations: pd.DataFrame,
                    now: dt.datetime) -> list[dict[str, Any]]:
    names = {}
    if stations is not None and not stations.empty:
        names = {r["station_id"]: r for _, r in stations.iterrows()}
    fired: list[dict[str, Any]] = []
    day = now.strftime("%Y-%m-%d")
    for _, row in current.iterrows():
        sid = row["station_id"]
        st = names.get(sid, {})
        label = f"{st.get('name', sid)} ({st.get('river', '')})".strip()
        if st.get("country"):
            label += f", {st['country']}"
        ref_label = st.get("reference_label") or "typical high"
        def _v(key):
            v = row.get(key)
            try:
                return None if v is None or pd.isna(v) else float(v)
            except (TypeError, ValueError):
                return None
        level, typical = _v("latest_level_m"), _v("typical_high_m")
        rise, hours_to = _v("rise_m_per_h"), _v("hours_to_typical_high")
        change24 = _v("change_24h_m")
        max_rec = st.get("max_on_record_m") if hasattr(st, "get") else None
        kind = str(st.get("value_kind") or "level") if hasattr(st, "get") else "level"
        warning = _v("warning_m") if "warning_m" in row else None
        danger = _v("danger_m") if "danger_m" in row else None
        # warning/danger live on the station record, not the gold row
        if warning is None and hasattr(st, "get"):
            try:
                warning = float(st.get("warning_m")) if st.get("warning_m") is not None else None
            except (TypeError, ValueError):
                warning = None
        if danger is None and hasattr(st, "get"):
            try:
                danger = float(st.get("danger_m")) if st.get("danger_m") is not None else None
            except (TypeError, ValueError):
                danger = None
        unit = "m3/s" if kind == "discharge" else "m"
        if level is not None and danger is not None and level >= danger:
            fired.append({
                "station_id": sid, "rule": "above_danger_level", "severity": "severe",
                "message": (f"{label} is at {level:.2f} {unit}, at or above its "
                            f"published danger/alarm level of {danger:.2f} {unit} "
                            f"({ref_label})."),
                "value": float(level), "threshold": float(danger),
                "dedupe_key": f"{sid}|above_danger_level|{day}",
            })
        elif level is not None and warning is not None and level >= warning:
            fired.append({
                "station_id": sid, "rule": "above_warning_level", "severity": "warning",
                "message": (f"{label} is at {level:.2f} {unit}, at or above its "
                            f"published warning level of {warning:.2f} {unit} "
                            f"({ref_label})."),
                "value": float(level), "threshold": float(warning),
                "dedupe_key": f"{sid}|above_warning_level|{day}",
            })
        if kind == "discharge" and level is not None and change24 is not None \
                and level > 0 and change24 > 0:
            base = level - change24
            if base > 0 and change24 / base >= 0.5:
                fired.append({
                    "station_id": sid, "rule": "rapid_discharge_rise",
                    "severity": "warning",
                    "message": (f"{label} discharge is up {change24 / base * 100:.0f}% "
                                f"in 24 hours, now {level:.1f} m3/s"
                                + (" (modelled)." if str(st.get('source')) == 'omf' else ".")),
                    "value": float(change24 / base), "threshold": 0.5,
                    "dedupe_key": f"{sid}|rapid_discharge_rise|{day}",
                })

        if level is not None and typical is not None and level > typical:
            severity = "severe" if (max_rec and level >= 0.95 * float(max_rec)) else "warning"
            fired.append({
                "station_id": sid, "rule": "above_typical_high", "severity": severity,
                "message": (f"{label} is at {level:.2f} m, above its reference high "
                            f"({ref_label}) of {typical:.2f} m."),
                "value": float(level), "threshold": float(typical),
                "dedupe_key": f"{sid}|above_typical_high|{day}",
            })
        if kind == "level" and rise is not None and rise >= CONFIG.rapid_rise_m_per_h:
            fired.append({
                "station_id": sid, "rule": "rapid_rise", "severity": "warning",
                "message": (f"{label} is rising fast: {rise:.2f} m per hour "
                            f"(alert threshold {CONFIG.rapid_rise_m_per_h:.2f} m/h)."),
                "value": float(rise), "threshold": CONFIG.rapid_rise_m_per_h,
                "dedupe_key": f"{sid}|rapid_rise|{day}",
            })
        if hours_to is not None and hours_to <= CONFIG.projection_hours:
            fired.append({
                "station_id": sid, "rule": "projected_typical_high", "severity": "watch",
                "message": (f"At its current rise rate, {label} reaches its reference "
                            f"high ({ref_label}) in about {hours_to:.1f} hours."),
                "value": float(hours_to), "threshold": CONFIG.projection_hours,
                "dedupe_key": f"{sid}|projected_typical_high|{day}",
            })
    return fired


def persist_alerts(engine, fired: list[dict[str, Any]], now: dt.datetime) -> dict[str, int]:
    """Insert new alerts, refresh last_seen on repeats, resolve cleared ones."""
    fired_keys = {a["dedupe_key"] for a in fired}
    created = refreshed = resolved = 0
    with engine.begin() as conn:
        # Look up ALL alerts by dedupe key, not only active ones: an
        # alert that cleared and refires the same day must reactivate
        # its row — inserting a second row violates the unique key
        # and used to fail the whole pipeline run.
        existing = {
            r._mapping["dedupe_key"]: r._mapping
            for r in conn.execute(select(db.alerts))
        }
        active_keys = {k for k, r in existing.items() if r["active"]}
        for alert in fired:
            if alert["dedupe_key"] in existing:
                conn.execute(
                    update(db.alerts)
                    .where(db.alerts.c.dedupe_key == alert["dedupe_key"])
                    .values(last_seen=now, message=alert["message"],
                            value=alert["value"], severity=alert["severity"],
                            active=True)
                )
                refreshed += 1
            else:
                conn.execute(insert(db.alerts).values(
                    **alert, first_seen=now, last_seen=now, active=True))
                created += 1
        for key in active_keys:
            row = existing[key]
            if key not in fired_keys:
                conn.execute(
                    update(db.alerts).where(db.alerts.c.id == row["id"]).values(active=False))
                resolved += 1
    return {"created": created, "refreshed": refreshed, "resolved": resolved}
