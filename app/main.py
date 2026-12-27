"""FloodWatch dashboard API + static frontend (localhost:8002)."""
from __future__ import annotations

import datetime as dt
import logging
from pathlib import Path
from typing import Any

import pandas as pd
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import select

from app import db
from app.country_health import country_health
from app.config import CONFIG

log = logging.getLogger("floodwatch.api")
app = FastAPI(title="FloodWatch", docs_url="/api/docs", openapi_url="/api/openapi.json")
STATIC = Path(__file__).resolve().parent / "static"
_scheduler = None


def get_scheduler():
    global _scheduler
    if _scheduler is None:
        from pipeline.runner import Runner
        from pipeline.scheduler import Scheduler

        _scheduler = Scheduler(lambda: Runner(engine=_engine()))
    return _scheduler


def _engine():
    return db.init_db()


@app.on_event("startup")
def _startup() -> None:
    """First run: seed from the shipped real sample so the dashboard works
    offline immediately. Clearly labelled sample mode until a live run."""
    engine = _engine()
    if db.count(engine, db.stations) == 0 and (CONFIG.sample_dir / "manifest.json").exists():
        try:
            from pipeline.runner import Runner

            Runner(engine=engine).run_all("seed-sample", use_sample=True)
            log.info("Seeded warehouse from shipped sample data")
        except Exception:
            log.exception("Sample seeding failed; dashboard will show empty state")
    if CONFIG.scheduler_enabled:
        get_scheduler().start()  # live + automated from server start


@app.get("/api/overview")
def overview() -> dict[str, Any]:
    engine = _engine()
    with engine.connect() as conn:
        current = db.rows_as_dicts(conn.execute(select(db.station_current)))
        alerts = db.rows_as_dicts(conn.execute(
            select(db.alerts).where(db.alerts.c.active == True)  # noqa: E712
            .order_by(db.alerts.c.last_seen.desc())))
        last_run = conn.execute(
            select(db.pipeline_runs).order_by(db.pipeline_runs.c.id.desc()).limit(1)).first()
        newest = conn.execute(select(db.readings.c.ts).order_by(
            db.readings.c.ts.desc()).limit(1)).first()
        sample_only = conn.execute(
            select(db.raw_payloads.c.is_sample).order_by(
                db.raw_payloads.c.id.desc()).limit(1)).first()
        station_rows = db.rows_as_dicts(conn.execute(select(db.stations)))
        health_rows = db.rows_as_dicts(conn.execute(
            select(db.source_health).order_by(db.source_health.c.id.desc()).limit(50)))
    statuses: dict[str, int] = {}
    for row in current:
        statuses[row["status"]] = statuses.get(row["status"], 0) + 1
    countries = sorted({r.get("country") for r in station_rows if r.get("country")})
    continents = sorted({r.get("continent") for r in station_rows if r.get("continent")})
    latest_health: dict[str, Any] = {}
    for h in health_rows:
        latest_health.setdefault(h["source"], h)
    from pipeline.sources import SOURCE_META
    countries_health = country_health(engine)
    return {
        "countries": countries,
        "country_health_count": len(countries_health),
        "continents": continents,
        "sources": [{**SOURCE_META.get(k, {}), "key": k,
                     "health": latest_health.get(k)}
                    for k in sorted(SOURCE_META)],
        "scheduler": get_scheduler().state(),
        "server_time": dt.datetime.now(dt.timezone.utc).isoformat(),
        "stations": len(current),
        "statuses": statuses,
        "active_alerts": len(alerts),
        "alerts": alerts[:20],
        "readings": db.count(engine, db.readings),
        "newest_reading": db.aware(newest[0]).isoformat() if newest else None,
        "last_run": db.rows_as_dicts([last_run])[0] if last_run else None,
        "sample_mode": bool(sample_only and sample_only[0]),
        "lake_backend": CONFIG.lake_backend,
        "database": "postgresql" if CONFIG.database_url.startswith("postgresql") else "sqlite",
        "safety_note": ("FloodWatch is an informational tool over public data. "
                        "It is not an official warning system — always follow "
                        "official flood warnings for your area."),
        "threshold_note": ("Reference highs are only shown where the source agency "
                           "publishes them (labelled per gauge); they are not "
                           "official danger levels and are never invented."),
        "coverage_note": ("Every inhabited continent is covered. Gauges are real "
                          "agency stations; major rivers without an open gauge "
                          "feed (much of Africa, Asia's great rivers) show "
                          "modelled discharge from GloFAS, labelled as modelled. "
                          "Antarctica has no rivers or gauges."),
    }


@app.get("/api/stations")
def stations(search: str = "", status: str = "", country: str = "",
             continent: str = "", source: str = "",
             sort: str = Query("danger", pattern="^(danger|rise|rain|name)$")) -> list[dict[str, Any]]:
    engine = _engine()
    with engine.connect() as conn:
        station_rows = {r["station_id"]: r for r in
                        db.rows_as_dicts(conn.execute(select(db.stations)))}
        current = db.rows_as_dicts(conn.execute(select(db.station_current)))
    out = []
    for row in current:
        st = station_rows.get(row["station_id"], {})
        merged = {**st, **row}
        hay = (f"{merged.get('name','')} {merged.get('river','')} "
               f"{merged.get('catchment','')} {merged.get('country','')}").lower()
        if search and search.lower() not in hay:
            continue
        if status and merged.get("status") != status:
            continue
        if country and merged.get("country") != country:
            continue
        if continent and merged.get("continent") != continent:
            continue
        if source and merged.get("source") != source:
            continue
        out.append(merged)
    rank = {"extreme": 0, "above_typical": 1, "rising_fast": 2, "normal": 3, "no_data": 4}
    if sort == "danger":
        out.sort(key=lambda r: (rank.get(r.get("status"), 5),
                                -(r.get("pct_of_typical_high") or -1)))
    elif sort == "rise":
        out.sort(key=lambda r: -(r.get("rise_m_per_h") or -999))
    elif sort == "rain":
        out.sort(key=lambda r: -(r.get("rain_24h_mm") or -1))
    else:
        out.sort(key=lambda r: str(r.get("name", "")))
    return out


@app.get("/api/stations/{station_id}")
def station_detail(station_id: str, hours: int = 168) -> dict[str, Any]:
    engine = _engine()
    with engine.connect() as conn:
        st = conn.execute(select(db.stations).where(
            db.stations.c.station_id == station_id)).first()
        if not st:
            raise HTTPException(404, "Station not found")
        current = conn.execute(select(db.station_current).where(
            db.station_current.c.station_id == station_id)).first()
        readings_rows = db.rows_as_dicts(conn.execute(
            select(db.readings).where(db.readings.c.station_id == station_id)
            .order_by(db.readings.c.ts.desc()).limit(hours * 4)))
        cell = conn.execute(select(db.station_weather.c.cell_key).where(
            db.station_weather.c.station_id == station_id)).first()
        weather_rows = []
        if cell:
            weather_rows = db.rows_as_dicts(conn.execute(
                select(db.weather).where(db.weather.c.cell_key == cell[0])
                .order_by(db.weather.c.ts.desc()).limit(hours + 48)))
        station_alerts = db.rows_as_dicts(conn.execute(
            select(db.alerts).where(db.alerts.c.station_id == station_id,
                                    db.alerts.c.active == True)))  # noqa: E712
    series = [{"ts": r["ts"], "level_m": r["level_m"],
               "flow_cms": r.get("flow_cms")} for r in reversed(readings_rows)]
    rain = [{"ts": r["ts"], "precipitation_mm": r["precipitation_mm"],
             "temperature_c": r["temperature_c"]} for r in reversed(weather_rows)]
    return {
        "station": db.rows_as_dicts([st])[0],
        "current": db.rows_as_dicts([current])[0] if current else None,
        "series": series,
        "rain": rain,
        "alerts": station_alerts,
    }


@app.get("/api/alerts")
def alerts(active_only: bool = True) -> list[dict[str, Any]]:
    engine = _engine()
    stmt = select(db.alerts).order_by(db.alerts.c.last_seen.desc()).limit(200)
    if active_only:
        stmt = stmt.where(db.alerts.c.active == True)  # noqa: E712
    with engine.connect() as conn:
        rows = db.rows_as_dicts(conn.execute(stmt))
        names = {r["station_id"]: r for r in
                 db.rows_as_dicts(conn.execute(select(db.stations)))}
    for row in rows:
        st = names.get(row["station_id"], {})
        row["station_name"] = st.get("name", row["station_id"])
        row["river"] = st.get("river", "")
        row["country"] = st.get("country", "")
    return rows


@app.get("/api/pipeline")
def pipeline_status() -> dict[str, Any]:
    engine = _engine()
    with engine.connect() as conn:
        runs = db.rows_as_dicts(conn.execute(
            select(db.pipeline_runs).order_by(db.pipeline_runs.c.id.desc()).limit(20)))
        checks = []
        if runs:
            checks = db.rows_as_dicts(conn.execute(
                select(db.quality_checks)
                .where(db.quality_checks.c.run_id == runs[0]["id"])))
        quarantine_by_reason: dict[str, int] = {}
        for r in conn.execute(select(db.quarantine.c.reason)):
            quarantine_by_reason[r[0]] = quarantine_by_reason.get(r[0], 0) + 1
    for run in runs:
        started = db.aware(run.get("started_at"))
        finished = db.aware(run.get("finished_at"))
        run["duration_seconds"] = (
            round((finished - started).total_seconds(), 3)
            if started and finished else None)
    countries = country_health(engine)
    return {
        # Country-complete health: every covered country, modelled
        # countries individually named. source_health is kept as the
        # same list for compatibility; it is no longer 14 adapters.
        "country_health": countries,
        "source_health": countries,
        "country_count": len(countries),
        "scheduler": get_scheduler().state(),
        "runs": runs,
        "latest_quality_checks": checks,
        "quarantine_by_reason": quarantine_by_reason,
        "counts": {
            "stations": db.count(engine, db.stations),
            "readings": db.count(engine, db.readings),
            "weather_rows": db.count(engine, db.weather),
            "raw_payloads": db.count(engine, db.raw_payloads),
            "quarantine_rows": db.count(engine, db.quarantine),
        },
        "lake_backend": CONFIG.lake_backend,
        "engine_config": CONFIG.engine,
    }


@app.post("/api/pipeline/run")
def pipeline_run(wait: bool = False) -> JSONResponse:
    """Manual run. Default: starts in the background; the dashboard
    auto-refreshes when it lands. ?wait=true blocks (tests/scripts)."""
    from pipeline.ingest import FetchError
    from pipeline.runner import Runner

    if not wait:
        started = get_scheduler().trigger_now()
        return JSONResponse({
            "ok": True, "started": started, "already_running": not started,
            "message": ("Pipeline run started — live worldwide data is on "
                        "its way. This page updates itself when it lands."
                        if started else
                        "A pipeline run is already in progress — no need to "
                        "start another. This page updates itself when it lands.")})
    try:
        result = Runner(engine=_engine()).run_all("dashboard")
        return JSONResponse({"ok": True, "result": _jsonable(result)})
    except FetchError as exc:
        return JSONResponse({"ok": False, "message": str(exc)}, status_code=502)
    except Exception:  # plain words, no traceback to the UI
        log.exception("pipeline run failed")
        return JSONResponse(
            {"ok": False,
             "message": ("The pipeline run hit an unexpected problem and "
                         "stopped. Your existing data is untouched and still "
                         "shown; automation will retry on schedule.")},
            status_code=500)


@app.post("/api/pipeline/scheduler/pause")
def scheduler_pause() -> dict[str, Any]:
    get_scheduler().pause()
    return {"ok": True, "scheduler": get_scheduler().state()}


@app.post("/api/pipeline/scheduler/resume")
def scheduler_resume() -> dict[str, Any]:
    sched = get_scheduler()
    sched.resume()
    if CONFIG.scheduler_enabled:
        sched.start()
    return {"ok": True, "scheduler": sched.state()}


@app.post("/api/pipeline/seed-sample")
def pipeline_seed() -> JSONResponse:
    from pipeline.runner import Runner

    try:
        result = Runner(engine=_engine()).run_all("seed-sample", use_sample=True)
        return JSONResponse({"ok": True, "result": _jsonable(result)})
    except Exception:
        log.exception("sample seed failed")
        return JSONResponse(
            {"ok": False,
             "message": "Loading the shipped sample hit a problem; see server log."},
            status_code=500)


def _jsonable(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, (dt.datetime, pd.Timestamp)):
        return obj.isoformat()
    return obj


if STATIC.exists():
    app.mount("/assets", StaticFiles(directory=STATIC / "assets"), name="assets") \
        if (STATIC / "assets").exists() else None

    @app.get("/{path:path}")
    def spa(path: str):
        index = STATIC / "index.html"
        if index.exists():
            return FileResponse(index)
        return JSONResponse({"message": "FloodWatch API running. Frontend not built."})
