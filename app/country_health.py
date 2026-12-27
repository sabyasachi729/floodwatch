"""Country-complete source health.

Health is recorded per adapter (14 feeds), but coverage is per
country (55 in the shipped sample) because modelled discharge spans
dozens of countries. This module derives the dashboard view from the
warehouse itself — every country with stations is listed, counts and
newest readings come from stored data, and a failed fetch therefore
shows last good data instead of a misleading empty country.
"""
from __future__ import annotations

import datetime as dt
from collections import Counter, defaultdict
from typing import Any

from sqlalchemy import func, select

from app import db


def _iso(value: Any) -> str | None:
    aware = db.aware(value)
    return aware.isoformat() if aware else None


def _plain_time(value: Any) -> str:
    aware = db.aware(value)
    if not aware:
        return "an earlier run"
    return aware.strftime("%d %b %H:%M UTC")


def country_health(engine, now: dt.datetime | None = None) -> list[dict[str, Any]]:
    """One row per covered country, reconciling with station countries."""
    from pipeline.sources import SOURCE_META

    now = now or dt.datetime.now(dt.timezone.utc)

    with engine.connect() as conn:
        station_rows = db.rows_as_dicts(conn.execute(select(
            db.stations.c.station_id, db.stations.c.country,
            db.stations.c.continent, db.stations.c.source,
            db.stations.c.value_kind)))
        reading_rows = conn.execute(
            select(db.readings.c.station_id,
                   func.count().label("readings"),
                   func.max(db.readings.c.ts).label("latest_ts"))
            .group_by(db.readings.c.station_id)).fetchall()
        health_rows = db.rows_as_dicts(conn.execute(
            select(db.source_health)
            .order_by(db.source_health.c.id.desc()).limit(1000)))

    readings_by_station = {
        row._mapping["station_id"]: (
            int(row._mapping["readings"] or 0), row._mapping["latest_ts"])
        for row in reading_rows
    }
    latest_health: dict[str, dict[str, Any]] = {}
    last_success: dict[str, Any] = {}
    for row in health_rows:
        latest_health.setdefault(row["source"], row)
        if row.get("status") in ("ok", "degraded"):
            last_success.setdefault(row["source"], row.get("checked_at"))

    grouped: dict[str, dict[str, Any]] = {}
    for station in station_rows:
        country = (station.get("country") or "").strip()
        if not country:
            continue
        entry = grouped.setdefault(country, {
            "country": country,
            "continents": Counter(),
            "stations": 0,
            "gauge_stations": 0,
            "modelled_stations": 0,
            "readings": 0,
            "latest_reading_ts": None,
            "source_keys": set(),
            "source_stations": Counter(),
            "source_readings": Counter(),
            "source_latest": {},
        })
        entry["continents"][station.get("continent") or ""] += 1
        entry["stations"] += 1
        source = station.get("source") or ""
        entry["source_keys"].add(source)
        entry["source_stations"][source] += 1
        if source == "omf":
            entry["modelled_stations"] += 1
        else:
            entry["gauge_stations"] += 1
        count, latest = readings_by_station.get(station["station_id"], (0, None))
        entry["readings"] += count
        entry["source_readings"][source] += count
        latest_aware = db.aware(latest)
        if latest_aware:
            current = db.aware(entry["latest_reading_ts"])
            if current is None or latest_aware > current:
                entry["latest_reading_ts"] = latest_aware
            source_current = db.aware(entry["source_latest"].get(source))
            if source_current is None or latest_aware > source_current:
                entry["source_latest"][source] = latest_aware

    continent_order = {
        "Europe": 0, "Asia": 1, "Africa": 2, "North America": 3,
        "South America": 4, "Oceania": 5,
    }
    out: list[dict[str, Any]] = []
    for entry in grouped.values():
        sources = []
        statuses = []
        messages = []
        for key in sorted(entry["source_keys"]):
            meta = SOURCE_META.get(key, {})
            health = latest_health.get(key)
            status = (health or {}).get("status") or "stored"
            statuses.append(status)
            source_name = meta.get("name") or key or "Gauge source"
            message = (health or {}).get("message") or ""
            if status in ("failed", "degraded") and message:
                messages.append(message)
            latest_source = db.aware(entry["source_latest"].get(key))
            age_hours = (max(0.0, (now - latest_source).total_seconds() / 3600)
                         if latest_source else None)
            stale_after = float(meta.get("stale_after_hours") or 6)
            sources.append({
                "key": key,
                "name": source_name,
                "kind": "modelled" if key == "omf" else "gauge",
                "status": status,
                "stations": int(entry["source_stations"][key]),
                "readings": int(entry["source_readings"][key]),
                "latest_reading_ts": _iso(entry["source_latest"].get(key)),
                "checked_at": _iso((health or {}).get("checked_at")),
                "last_checked_at": _iso((health or {}).get("checked_at")),
                "last_success_at": _iso(last_success.get(key)),
                "message": message,
                "cadence": meta.get("cadence", "every cycle"),
                "publish_label": meta.get("publish_label", ""),
                "age_hours": round(age_hours, 2) if age_hours is not None else None,
                "stale_after_hours": stale_after,
                # Silence judged against this agency's own publish
                # pace: a daily source at 9h is normal, a 15-minute
                # source silent for 6h+ is genuinely old.
                "freshness": ("no-data" if age_hours is None else
                              "old" if age_hours > stale_after else "normal"),
            })

        has_stored = entry["stations"] > 0 and entry["readings"] > 0
        failed = [s for s in sources if s["status"] == "failed"]
        degraded = [s for s in sources if s["status"] == "degraded"]
        # Gauge data older than the agency's own publish pace allows.
        # Modelled-only countries are judged on the modelled pace.
        old_sources = [s for s in sources if s["freshness"] == "old"
                       and (s["kind"] == "gauge" or not entry["gauge_stations"])]
        if failed and not has_stored:
            status = "failed"
        elif failed or degraded:
            # A timeout is a freshness warning when last good data is
            # still on screen — never an empty country.
            status = "warning"
        elif old_sources:
            status = "stale"
        elif statuses and all(s == "ok" for s in statuses):
            status = "ok"
        else:
            status = "stored"

        message = ""
        if failed or degraded:
            names = ", ".join(s["name"] for s in failed + degraded)
            if has_stored:
                message = (
                    f"{names} did not fully answer on the last check. "
                    f"Showing last good data from "
                    f"{_plain_time(entry['latest_reading_ts'])}; "
                    "retrying automatically.")
            else:
                message = (
                    f"{names} did not answer and no stored readings are "
                    "available yet; retrying automatically.")
            # Keep the specific plain-words source message available
            # without letting it replace the last-good explanation.
            if messages:
                message = f"{messages[0]} {message}"
        elif status == "stale":
            worst = max(old_sources, key=lambda s: s["age_hours"] or 0)
            message = (
                f"Fetch is working, but the agency's newest reading is "
                f"{worst['age_hours']:.0f} h old ({worst['publish_label']}). "
                "That is slower than this agency normally publishes, so "
                "treat the level as old until it updates.")
        elif status == "stored":
            message = "Stored data is shown; the next live check will update this country."
        elif status == "ok":
            # Say why the age on the card is (or is not) a problem.
            gauge_sources = [s for s in sources if s["kind"] == "gauge"]
            if gauge_sources:
                main = gauge_sources[0]
                message = (f"Working. Agency publishes {main['publish_label']}; "
                           "newest-data age above is normal for it.")
            else:
                message = ("Modelled estimate only — no public gauge feed "
                           "could be verified for this country. Daily "
                           "modelled discharge, not a measurement.")
        if entry["modelled_stations"] and entry["gauge_stations"] \
                and status == "ok":
            message += " Modelled rivers are labelled separately."

        continent = entry["continents"].most_common(1)[0][0] if entry["continents"] else ""
        # Card "newest" must reflect gauges where gauges exist: a
        # modelled value dated today must not mask 2-day-old gauges.
        gauge_latest = [db.aware(entry["source_latest"].get(s["key"]))
                        for s in sources if s["kind"] == "gauge"]
        gauge_latest = [t for t in gauge_latest if t]
        display_latest = (max(gauge_latest) if gauge_latest
                          else entry["latest_reading_ts"])
        out.append({
            "country": entry["country"],
            "continent": continent,
            "status": status,
            "stations": int(entry["stations"]),
            "gauge_stations": int(entry["gauge_stations"]),
            "modelled_stations": int(entry["modelled_stations"]),
            "readings": int(entry["readings"]),
            "latest_reading_ts": _iso(display_latest),
            "sources": sources,
            "source_names": [s["name"] for s in sources],
            "source": ", ".join(s["key"] for s in sources),
            "modelled_only": entry["modelled_stations"] > 0 and entry["gauge_stations"] == 0,
            "has_modelled": entry["modelled_stations"] > 0,
            "message": message,
            # Oldest source check, not newest: for a mixed
            # gauge+modelled country this proves BOTH were checked,
            # instead of one fresh check masking an older other.
            "checked_at": min(
                [s["checked_at"] for s in sources if s["checked_at"]],
                default=None),
            "last_checked_at": min(
                [s["last_checked_at"] for s in sources
                 if s.get("last_checked_at")], default=None),
            "last_success_at": max(
                [s["last_success_at"] for s in sources
                 if s.get("last_success_at")], default=None),
            # Failed/degraded countries are retried inside the same
            # cycle where budget allows, else on the next 3-minute
            # cycle; the card states this instead of leaving the
            # user guessing when fresh data might land.
            "next_retry_label": (
                "Checked again on the next 3-minute cycle — sooner "
                "inside this cycle if time allows (rate-limited "
                "sources wait for the next cycle)."
                if status == "warning" else ""),
        })

    out.sort(key=lambda row: (
        continent_order.get(row["continent"], 99), row["country"].lower()))
    return out
