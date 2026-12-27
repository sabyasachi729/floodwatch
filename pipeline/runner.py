"""Pipeline runner: worldwide ingest -> lake zones -> transform ->
quality -> alerts.

Multi-source: each country adapter runs independently; one source
failing never blocks the others and per-source health is recorded.
Incremental loading via watermarks; idempotent re-runs via
primary-key upserts; every run recorded with the engine actually used.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

import pandas as pd
from sqlalchemy import delete, func, insert, select, update

from app import db
from app.config import CONFIG
from pipeline import alerts as alerts_mod
from pipeline import ingest, lake as lake_mod, quality as quality_mod, sources, transform
from pipeline.ingest import FetchError

log = logging.getLogger("floodwatch.runner")


def choose_engine() -> tuple[str, str]:
    want = CONFIG.engine.lower()
    if want == "pandas":
        return "pandas", "local engine selected by config"
    from pipeline.spark_jobs import spark_available

    ok, reason = spark_available()
    if want == "spark":
        if not ok:
            raise RuntimeError(f"TRANSFORM_ENGINE=spark but {reason}. "
                               "Install Java + requirements-spark.txt, or use auto/pandas.")
        return "spark", reason
    return ("spark", reason) if ok else ("pandas", f"local engine ({reason})")


class Runner:
    def __init__(self, engine=None, lake=None):
        self.db = db.init_db(engine)
        self.lake = lake or lake_mod.get_lake()
        self.timings: dict[str, float] = {}
        self._raw_queue: list[dict[str, Any]] = []

    def _timed(self, key: str, started: float) -> None:
        self.timings[key] = round(time.perf_counter() - started, 3)

    # ---------------------------------------------------------- run record
    def _start_run(self, trigger: str, engine_name: str) -> int:
        with self.db.begin() as conn:
            res = conn.execute(insert(db.pipeline_runs).values(
                started_at=db.utcnow(), trigger=trigger, engine=engine_name,
                status="running"))
            return int(res.inserted_primary_key[0])

    def _finish_run(self, run_id: int, status: str, counts: dict[str, int],
                    verdict: str, message: str) -> None:
        with self.db.begin() as conn:
            conn.execute(update(db.pipeline_runs).where(db.pipeline_runs.c.id == run_id).values(
                finished_at=db.utcnow(), status=status,
                rows_bronze=counts.get("bronze", 0), rows_silver=counts.get("silver", 0),
                rows_quarantine=counts.get("quarantine", 0), rows_gold=counts.get("gold", 0),
                quality_verdict=verdict, message=message[:2000]))

    def _record_raw(self, meta: dict[str, Any], row_count: int, is_sample: bool) -> None:
        self._queue_raw(meta, row_count, is_sample)
        self._flush_raw()

    def _queue_raw(self, meta: dict[str, Any], row_count: int,
                   is_sample: bool) -> None:
        self._raw_queue.append({
            "source": meta["source"],
            "fetched_at": transform.parse_ts(meta["fetched_at"]) or db.utcnow(),
            "uri": meta["uri"], "row_count": row_count,
            "byte_count": meta["byte_count"], "checksum": meta["checksum"],
            "is_sample": is_sample})

    def _flush_raw(self) -> None:
        """Insert raw-payload metadata in one transaction, not hundreds."""
        if not self._raw_queue:
            return
        rows, self._raw_queue = self._raw_queue, []
        with self.db.begin() as conn:
            conn.execute(insert(db.raw_payloads), rows)

    def _stored_source_totals(self) -> dict[str, dict[str, Any]]:
        with self.db.connect() as conn:
            station_rows = conn.execute(
                select(db.stations.c.source, func.count().label("stations"))
                .group_by(db.stations.c.source)).fetchall()
            reading_rows = conn.execute(
                select(db.stations.c.source,
                       func.count(db.readings.c.ts).label("readings"),
                       func.max(db.readings.c.ts).label("latest_ts"))
                .join(db.readings,
                      db.readings.c.station_id == db.stations.c.station_id,
                      isouter=True)
                .group_by(db.stations.c.source)).fetchall()
        totals: dict[str, dict[str, Any]] = {}
        for row in station_rows:
            totals[row._mapping["source"] or ""] = {
                "stations": int(row._mapping["stations"] or 0),
                "readings": 0, "latest_ts": None}
        for row in reading_rows:
            entry = totals.setdefault(row._mapping["source"] or "", {
                "stations": 0, "readings": 0, "latest_ts": None})
            entry["readings"] = int(row._mapping["readings"] or 0)
            entry["latest_ts"] = db.aware(row._mapping["latest_ts"])
        return totals

    def _record_source_health(self, run_id: int, results: list[sources.SourceResult],
                              checked_at: dt.datetime) -> None:
        """Record adapter health with stored totals.

        A failed source keeps its last-good station/reading counts and
        newest timestamp here; zero is only shown when nothing is
        actually stored. Sources skipped under SMART_CADENCE keep
        their previous health row (and its older checked_at) instead
        of being overwritten as empty; by default nothing is skipped.
        """
        totals = self._stored_source_totals()
        rows = []
        for r in results:
            if r.skipped_reason:
                continue
            fetched_latest = None
            for items in r.readings.values():
                for item in items:
                    ts = transform.parse_ts(item.get("dateTime"))
                    if ts and (fetched_latest is None or ts > fetched_latest):
                        fetched_latest = ts
            stored = totals.get(r.key, {})
            latest = stored.get("latest_ts") or fetched_latest
            if not r.ok:
                status = "failed"
                message = r.error[:500]
            elif r.warning:
                status = "degraded"
                message = r.warning[:500]
            else:
                status = "ok"
                message = ""
            rows.append({
                "run_id": run_id, "source": r.key, "country": r.country,
                "status": status,
                "stations": int(stored.get("stations", len(r.stations))),
                "readings": int(stored.get(
                    "readings", sum(len(v) for v in r.readings.values()))),
                "latest_reading_ts": latest,
                "message": message,
                "checked_at": r.checked_at or checked_at,
            })
        if rows:
            with self.db.begin() as conn:
                conn.execute(insert(db.source_health), rows)

    # ------------------------------------------------------------- bronze
    def _known_stations(self) -> list[dict[str, Any]]:
        with self.db.connect() as conn:
            return db.rows_as_dicts(conn.execute(select(db.stations)))

    def _latest_source_health(self) -> dict[str, dict[str, Any]]:
        with self.db.connect() as conn:
            rows = db.rows_as_dicts(conn.execute(
                select(db.source_health)
                .order_by(db.source_health.c.id.desc()).limit(500)))
        latest: dict[str, dict[str, Any]] = {}
        for row in rows:
            latest.setdefault(row["source"], row)
        return latest

    def _weather_due(self, fetched_at: dt.datetime,
                     explicit_since: dt.datetime | None) -> tuple[bool, int, str]:
        if explicit_since is not None:
            days = max(1, min(CONFIG.history_days,
                              (fetched_at - explicit_since).days + 2))
            return True, days, "backfill window"
        with self.db.connect() as conn:
            weather_rows = conn.execute(
                select(func.count()).select_from(db.weather)).scalar() or 0
            last_raw = conn.execute(
                select(func.max(db.raw_payloads.c.fetched_at))
                .where(db.raw_payloads.c.source == "openmeteo")).scalar()
        if not weather_rows:
            return True, CONFIG.history_days, "first weather load"
        last = db.aware(last_raw)
        if last is None:
            return True, 2, "no weather fetch recorded"
        age_minutes = max(0.0, (fetched_at - last).total_seconds() / 60)
        # Window only needs to cover the gap since the last check
        # (plus forecast revisions); unchanged hours upsert as no-ops.
        days = max(1, min(CONFIG.history_days, int(age_minutes // 1440) + 1))
        if not CONFIG.smart_cadence:
            # Default rule: rainfall is checked every cycle too.
            return True, days, "rainfall checked every cycle"
        if age_minutes >= CONFIG.weather_refresh_minutes:
            return True, max(2, days), f"hourly weather refresh ({age_minutes:.0f} min old)"
        return False, 0, f"weather refreshed {age_minutes:.0f} min ago"

    def fetch_live(self, since: dt.datetime | None = None) -> dict[str, Any]:
        """Fetch every enabled source in parallel, incrementally.

        EVERYTHING is checked every cycle by default: every enabled
        river source (Australia, Poland, Finland, modelled discharge
        included) and rainfall. SMART_CADENCE=true opts back into
        slower checking for slow-publishing sources/weather. Each
        source has a hard deadline: a slow agency is marked timed out
        and retried next cycle instead of holding the whole run.
        """
        cycle_started = time.perf_counter()
        fetched_at = db.utcnow()
        watermarks = self._watermarks()
        known = self._known_stations()
        known_by_source: dict[str, list[dict[str, Any]]] = {}
        for station in known:
            known_by_source.setdefault(station.get("source") or "", []).append(station)
        history_start = fetched_at - dt.timedelta(days=CONFIG.history_days)
        limit = CONFIG.stations_per_source
        known_ea = [s["station_id"] for s in known_by_source.get("ea", [])]
        if CONFIG.station_refs.strip():
            known_ea = [r.strip() for r in CONFIG.station_refs.split(",") if r.strip()]

        def source_since(key: str) -> dt.datetime:
            if since is not None:
                return since
            stations = known_by_source.get(key, [])
            if not stations:
                return history_start
            marks = []
            for station in stations:
                mark = watermarks.get(f"{key}:{station['station_id']}")
                if mark is None:
                    return history_start
                marks.append(mark)
            overlap_hours = sources.SOURCE_META[key].get("overlap_hours")
            if overlap_hours is None:
                overlap_hours = (48 if sources.SOURCE_META[key].get(
                    "cadence") == "daily" else 2)
            overlap = dt.timedelta(hours=float(overlap_hours))
            start = max(history_start, min(marks) - overlap)
            cap_days = sources.SOURCE_META[key].get("max_window_days")
            if cap_days:
                start = max(start, fetched_at - dt.timedelta(days=cap_days))
            return start

        ea_since = {}
        for station_id in known_ea:
            mark = watermarks.get(f"ea:{station_id}")
            ea_since[station_id] = (
                since or (max(history_start,
                              fetched_at - dt.timedelta(days=3),
                              mark - dt.timedelta(hours=2))
                          if mark else history_start))

        latest_health = self._latest_source_health()
        keys = sources.enabled_sources()
        results_by_key: dict[str, sources.SourceResult] = {}
        to_fetch: list[str] = []
        for key in keys:
            meta = sources.SOURCE_META[key]
            # Adaptive cadence is OPT-IN only (SMART_CADENCE=true).
            # By default refresh_minutes is ignored and every source
            # is attempted every cycle, slow-publishing or not.
            refresh_minutes = (int(meta.get("refresh_minutes") or 0)
                               if CONFIG.smart_cadence else 0)
            if (CONFIG.smart_cadence and meta.get("cadence") == "daily"
                    and not refresh_minutes):
                refresh_minutes = CONFIG.daily_source_refresh_hours * 60
            if (since is None and refresh_minutes
                    and known_by_source.get(key)):
                health = latest_health.get(key) or {}
                checked = db.aware(health.get("checked_at"))
                if (checked and health.get("status") in ("ok", "degraded")
                        and fetched_at - checked < dt.timedelta(
                            minutes=refresh_minutes)):
                    skipped = sources.SourceResult(
                        key, meta["country"], meta["continent"])
                    pace = meta.get("publish_label", "slow-publishing source")
                    skipped.skipped_reason = (
                        f"Checked {checked:%d %b %H:%M UTC}; this source "
                        f"publishes {pace}, so it is checked every "
                        f"{refresh_minutes} minutes. Newest-data age is "
                        "shown per country.")
                    skipped.duration_seconds = 0.0
                    results_by_key[key] = skipped
                    continue
            to_fetch.append(key)

        # Weather starts alongside gauges, not after them.
        weather_due, weather_past_days, weather_reason = self._weather_due(
            fetched_at, since)
        known_cells: dict[str, tuple[float, float]] = {}
        for station in known:
            if station.get("lat") is not None and station.get("lon") is not None:
                known_cells.setdefault(
                    ingest.cell_key(float(station["lat"]), float(station["lon"])),
                    (float(station["lat"]), float(station["lon"])))
        weather_pool = ThreadPoolExecutor(max_workers=1)
        weather_future = None
        if weather_due and known_cells:
            weather_future = weather_pool.submit(
                self._fetch_weather_cells, known_cells, weather_past_days,
                fetched_at)

        def run_source(key: str, delay: float = 0.0) -> sources.SourceResult:
            meta = sources.SOURCE_META[key]
            if delay > 0:
                time.sleep(delay)
            started = time.perf_counter()
            attempt_at = db.utcnow()
            try:
                if key == "ea":
                    result = sources.fetch_ea(
                        source_since(key), known_ea, limit,
                        station_since=ea_since,
                        known_metadata={s["station_id"]: s for s in
                                        known_by_source.get("ea", [])})
                else:
                    result = sources.FETCHERS[key](source_since(key), limit)
            except Exception as exc:  # per-source isolation
                log.warning("source %s failed: %s", key, exc)
                result = sources.SourceResult(
                    key, meta["country"], meta["continent"])
                result.error = plain_source_error(meta["country"], exc)
            result.duration_seconds = round(time.perf_counter() - started, 3)
            result.checked_at = attempt_at
            result.rate_limited = bool(
                result.rate_limited
                or "rate limit" in (result.error or "").lower()
                or "rate limit" in (result.warning or "").lower())
            return result

        def fetch_pass(keys: list[str], budget: float,
                       stagger: bool) -> dict[str, sources.SourceResult]:
            """One pass over sources, staggered starts, hard budget."""
            order = {k: i for i, k in enumerate(sources.STAGGER_ORDER)}
            ordered = sorted(keys, key=lambda k: order.get(k, 99))
            got: dict[str, sources.SourceResult] = {}
            if not ordered:
                return got
            pool = ThreadPoolExecutor(max_workers=len(ordered))
            futures = {}
            for i, key in enumerate(ordered):
                # First four (the flaky home-connection feeds) start
                # immediately; the rest a few seconds apart.
                delay = 0.0 if (not stagger or i < 4) else min(20.0, (i - 3) * 2.5)
                futures[pool.submit(run_source, key, delay)] = key
            try:
                for future in as_completed(futures, timeout=max(1.0, budget)):
                    result = future.result()
                    got[result.key] = result
            except TimeoutError:
                log.warning("source deadline reached after %ss", budget)
            finally:
                pool.shutdown(wait=False, cancel_futures=True)
            return got

        if to_fetch:
            deadline = max(1, CONFIG.source_deadline_seconds)
            budget = max(deadline, CONFIG.fetch_budget_seconds)
            # Per-source deadline runs from its staggered start, so the
            # pass waits deadline + longest stagger, never the whole
            # cycle budget for one slow source.
            max_delay = min(20.0, max(0, len(to_fetch) - 4) * 2.5)
            first = fetch_pass(to_fetch, min(budget, deadline + max_delay),
                               stagger=True)
            results_by_key.update(first)
            for key in to_fetch:
                if key not in results_by_key:
                    meta = sources.SOURCE_META[key]
                    timed_out = sources.SourceResult(
                        key, meta["country"], meta["continent"])
                    timed_out.error = (
                        f"{meta['country']}: the source took too long to "
                        "answer (timeout). Last good data kept.")
                    timed_out.duration_seconds = float(deadline)
                    timed_out.checked_at = fetched_at
                    results_by_key[key] = timed_out
            # Sooner retry slot: a source that failed fast gets one
            # more attempt inside the same cycle (after the burst has
            # passed) instead of waiting a full 3 minutes — only when
            # the cycle budget genuinely allows it.
            # Rate-limited sources are NOT retried in-cycle (the
            # agency asked us to slow down); they are checked again
            # next cycle, never dropped from the rotation.
            failed_fast = [k for k in to_fetch
                           if k in first and first[k].error
                           and not first[k].rate_limited]
            elapsed = time.perf_counter() - cycle_started
            if (failed_fast and deadline >= 10
                    and elapsed < budget - deadline):
                log.info("retrying failed sources in-cycle: %s", failed_fast)
                retry = fetch_pass(failed_fast,
                                   budget - elapsed, stagger=False)
                for key, result in retry.items():
                    if result.ok or result.stations:
                        if not result.warning:
                            result.warning = (
                                "Recovered on an automatic retry inside "
                                "the same cycle.")
                        results_by_key[key] = result

        results = [results_by_key[key] for key in keys]
        bundle: dict[str, Any] = {
            "stations": [], "readings_by_station": {}, "weather": {},
            "fetched_at": fetched_at, "is_sample": False, "bronze_rows": 0,
            "source_results": results, "weather_status": weather_reason,
            "checked_sources": [r.key for r in results if r.checked],
            "weather_checked": bool(weather_due),
            "smart_cadence": bool(CONFIG.smart_cadence),
            "timings": {},
        }
        raw_started = time.perf_counter()
        for result in results:
            bundle["stations"].extend(result.stations)
            bundle["readings_by_station"].update(result.readings)
            bundle["bronze_rows"] += result.bronze_rows
            for name, payload, n in result.raw:
                meta = lake_mod.put_raw_json(
                    self.lake, result.key, name, payload, fetched_at)
                self._queue_raw(meta, n, False)
        self._flush_raw()
        bundle["timings"]["raw_lake_seconds"] = round(
            time.perf_counter() - raw_started, 3)
        bundle["timings"]["source_seconds"] = {
            r.key: r.duration_seconds for r in results}

        weather_started = time.perf_counter()
        weather_cells_done: set[str] = set()
        if weather_future is not None:
            try:
                weather, bronze, metas, warning = weather_future.result(
                    timeout=max(1, CONFIG.weather_deadline_seconds))
                bundle["weather"].update(weather)
                bundle["bronze_rows"] += bronze
                weather_cells_done.update(weather)
                for meta, n in metas:
                    self._queue_raw(meta, n, False)
                if warning:
                    bundle["weather_status"] = warning
            except TimeoutError:
                bundle["weather_status"] = (
                    "Weather took too long this cycle; showing last good "
                    "rainfall and retrying automatically.")
            finally:
                weather_pool.shutdown(wait=False, cancel_futures=True)
        else:
            weather_pool.shutdown(wait=False, cancel_futures=True)

        # New stations may need weather cells that were not known when
        # the parallel weather fetch started.
        fetched_cells: dict[str, tuple[float, float]] = {}
        for station in bundle["stations"]:
            if station.get("lat") is not None and station.get("lon") is not None:
                fetched_cells.setdefault(
                    ingest.cell_key(float(station["lat"]), float(station["lon"])),
                    (float(station["lat"]), float(station["lon"])))
        missing_cells = {cell: coords for cell, coords in fetched_cells.items()
                         if cell not in known_cells
                         and cell not in weather_cells_done}
        extra_cells = missing_cells or (
            fetched_cells if weather_due and not known_cells else {})
        if extra_cells:
            # Bounded like the main weather fetch: a slow weather
            # service must never hold the cycle hostage.
            extra_pool = ThreadPoolExecutor(max_workers=1)
            extra_future = extra_pool.submit(
                self._fetch_weather_cells, extra_cells,
                CONFIG.history_days if missing_cells else weather_past_days,
                fetched_at)
            try:
                # Extra weather shares the cycle window already used
                # by the sources; it never extends it by a full
                # weather deadline on top.
                window = (max(1, CONFIG.source_deadline_seconds)
                          + min(20.0, max(0, len(to_fetch) - 4) * 2.5))
                remaining = window - (time.perf_counter() - cycle_started)
                weather, bronze, metas, warning = extra_future.result(
                    timeout=max(0.2, min(
                        CONFIG.weather_deadline_seconds, remaining)))
                bundle["weather"].update(weather)
                bundle["bronze_rows"] += bronze
                for meta, n in metas:
                    self._queue_raw(meta, n, False)
                if warning:
                    bundle["weather_status"] = warning
            except TimeoutError:
                bundle["weather_status"] = (
                    "Weather took too long this cycle; showing last good "
                    "rainfall and retrying automatically.")
            finally:
                extra_pool.shutdown(wait=False, cancel_futures=True)
        self._flush_raw()
        bundle["timings"]["weather_wait_seconds"] = round(
            time.perf_counter() - weather_started, 3)
        bundle["timings"]["fetch_seconds"] = round(
            time.perf_counter() - cycle_started, 3)
        self.timings.update(bundle["timings"])
        return bundle

    def _fetch_weather_cells(
            self, cells: dict[str, tuple[float, float]], past_days: int,
            fetched_at: dt.datetime):
        """Batched Open-Meteo weather: ~50 cells per request, parallel."""
        items = list(cells.items())
        chunks = [items[i:i + 50] for i in range(0, len(items), 50)]

        def one(chunk):
            coords = [coords for _cell, coords in chunk]
            try:
                blocks = ingest.openmeteo_weather_batch(coords, past_days=past_days)
                return chunk, blocks, ""
            except FetchError as exc:
                log.warning("weather batch failed: %s", exc)
                return chunk, [], str(exc)

        weather: dict[str, Any] = {}
        metas: list[tuple[dict[str, Any], int]] = []
        bronze = 0
        failures = 0
        if chunks:
            with ThreadPoolExecutor(max_workers=min(4, len(chunks))) as pool:
                for chunk, blocks, error in pool.map(one, chunks):
                    if error:
                        failures += 1
                        continue
                    for (cell, (lat, lon)), payload in zip(chunk, blocks):
                        weather[cell] = {"lat": lat, "long": lon,
                                         "payload": payload}
                        n = len((payload.get("hourly") or {}).get("time") or [])
                        bronze += n
                        meta = lake_mod.put_raw_json(
                            self.lake, "openmeteo",
                            f"weather_{cell.replace(',', '_')}",
                            payload, fetched_at)
                        metas.append((meta, n))
        warning = ""
        if failures:
            warning = (f"{failures} weather batch(es) did not answer; "
                       "showing last good rainfall for those places.")
        return weather, bronze, metas, warning

    def _fetch_weather(self, bundle: dict[str, Any], fetched_at: dt.datetime) -> None:
        """Compatibility wrapper: batched weather for a bundle."""
        cells: dict[str, tuple[float, float]] = {}
        for st in bundle["stations"]:
            lat, lon = st.get("lat"), st.get("lon")
            if lat is None or lon is None:
                continue
            cells.setdefault(ingest.cell_key(float(lat), float(lon)),
                             (float(lat), float(lon)))
        weather, bronze, metas, warning = self._fetch_weather_cells(
            cells, CONFIG.history_days, fetched_at)
        bundle["weather"].update(weather)
        bundle["bronze_rows"] += bronze
        for meta, n in metas:
            self._queue_raw(meta, n, bundle.get("is_sample", False))
        self._flush_raw()
        if warning:
            bundle["weather_status"] = warning

    def load_sample_bundle(self) -> dict[str, Any]:
        """Load shipped real sample payloads (UK + worldwide, labelled)."""
        sample = CONFIG.sample_dir
        manifest = json.loads((sample / "manifest.json").read_text(encoding="utf-8"))
        fetched_at = transform.parse_ts(manifest["fetched_at"]) or db.utcnow()
        bundle: dict[str, Any] = {
            "stations": [], "readings_by_station": {}, "weather": {},
            "fetched_at": fetched_at, "is_sample": True, "bronze_rows": 0,
            "source_results": [], "health_checked_at": fetched_at,
            "weather_status": "shipped sample weather", "timings": {},
        }
        # UK sample (original files, station ids unchanged for continuity)
        details = json.loads((sample / "ea_station_details.json").read_text(encoding="utf-8"))
        readings = json.loads((sample / "ea_readings.json").read_text(encoding="utf-8"))
        weather = json.loads((sample / "openmeteo_weather.json").read_text(encoding="utf-8"))
        ea = sources.SourceResult("ea", "United Kingdom", "Europe")
        measure_station: dict[str, str] = {}
        for detail in details:
            rec = transform.station_record(detail)
            if not rec["station_id"]:
                continue
            ea.stations.append(rec)
            measure = ingest.level_measure(detail)
            if measure:
                measure_station[ingest.measure_id(measure)] = rec["station_id"]
            meta = lake_mod.put_raw_json(
                self.lake, "ea", f"sample_station_{rec['station_id']}", detail, fetched_at)
            self._queue_raw(meta, 1, True)
        for mid, payload in readings.items():
            sid = measure_station.get(mid, "")
            items = [{"dateTime": i.get("dateTime"), "value": i.get("value"),
                      "flow_cms": None} for i in (payload or {}).get("items", [])]
            if sid:
                ea.readings[sid] = items
            ea.bronze_rows += len(items)
            meta = lake_mod.put_raw_json(
                self.lake, "ea", f"sample_readings_{mid}", payload, fetched_at)
            self._queue_raw(meta, len(items), True)
        bundle["source_results"].append(ea)
        # Worldwide sample (other countries)
        global_file = sample / "global_sample.json"
        if global_file.exists():
            glob = json.loads(global_file.read_text(encoding="utf-8"))
            by_source: dict[str, sources.SourceResult] = {}
            for st in glob.get("stations", []):
                key = st.get("source", "")
                meta_src = sources.SOURCE_META.get(key, {})
                res = by_source.setdefault(key, sources.SourceResult(
                    key, meta_src.get("country", st.get("country", "")),
                    meta_src.get("continent", st.get("continent", ""))))
                res.stations.append(st)
            for sid, items in (glob.get("readings") or {}).items():
                key = sid.split(":", 1)[0]
                if key in by_source:
                    by_source[key].readings[sid] = items
                    by_source[key].bronze_rows += len(items)
            for key, res in by_source.items():
                bundle["source_results"].append(res)
                meta = lake_mod.put_raw_json(
                    self.lake, key, "sample_global",
                    {"stations": res.stations, "readings": res.readings}, fetched_at)
                self._queue_raw(meta, res.bronze_rows, True)
            weather.update(glob.get("weather") or {})
        for res in bundle["source_results"]:
            bundle["stations"].extend(res.stations)
            bundle["readings_by_station"].update(res.readings)
            bundle["bronze_rows"] += res.bronze_rows
        bundle["weather"] = weather
        for cell, entry in weather.items():
            payload = entry.get("payload") or {}
            n = len((payload.get("hourly") or {}).get("time") or [])
            bundle["bronze_rows"] += n
            meta = lake_mod.put_raw_json(
                self.lake, "openmeteo", f"sample_weather_{cell.replace(',', '_')}",
                payload, fetched_at)
            self._queue_raw(meta, n, True)
        self._flush_raw()
        return bundle

    # ------------------------------------------------- silver/gold/quality
    def _normalize_bundle(self, bundle: dict[str, Any]) -> dict[str, Any]:
        """Accept the legacy single-source bundle shape (tests/fixtures)."""
        if "stations" in bundle:
            return bundle
        stations = [transform.station_record(d) for d in bundle.get("details", [])]
        measure_station: dict[str, str] = {}
        for detail in bundle.get("details", []):
            measure = ingest.level_measure(detail)
            if measure:
                measure_station[ingest.measure_id(measure)] = detail.get("stationReference", "")
        readings: dict[str, list] = {}
        for mid, payload in (bundle.get("readings") or {}).items():
            sid = measure_station.get(mid, "")
            items = [{"dateTime": i.get("dateTime"), "value": i.get("value"),
                      "flow_cms": i.get("flow_cms")}
                     for i in (payload or {}).get("items", [])]
            if sid:
                readings[sid] = items
            else:
                readings.setdefault("", []).extend(items)
        ea = sources.SourceResult("ea", "United Kingdom", "Europe")
        ea.stations, ea.readings = stations, readings
        ea.bronze_rows = bundle.get("bronze_rows", 0)
        return {**bundle, "stations": stations, "readings_by_station": readings,
                "source_results": [ea]}

    def _changed_records(self, table, records: list[dict[str, Any]],
                         pk: list[str],
                         ignore: set[str] | None = None) -> list[dict[str, Any]]:
        """Only new/changed rows need writing.

        Incremental cycles overlap the watermark window on purpose;
        comparing against stored rows avoids rewriting thousands of
        identical readings/weather rows every 3 minutes.
        """
        if not records:
            return []
        ignore = ignore or set()
        cols = [c for c in table.c.keys() if c not in pk and c not in ignore]
        first_pk = pk[0]
        keys = sorted({str(r[first_pk]) for r in records})
        existing: dict[tuple, dict[str, Any]] = {}
        needed = list(dict.fromkeys(pk + [c for c in cols
                                          if any(c in r for r in records)]))
        stamps = [db.aware(r["ts"]) for r in records if r.get("ts")] \
            if "ts" in pk else []
        with self.db.connect() as conn:
            for i in range(0, len(keys), 400):
                stmt = select(*[table.c[c] for c in needed]).where(
                    table.c[first_pk].in_(keys[i:i + 400]))
                if stamps:
                    stmt = stmt.where(table.c.ts >= min(stamps),
                                      table.c.ts <= max(stamps))
                for row in conn.execute(stmt):
                    mapping = row._mapping
                    existing[tuple(
                        db.aware(mapping[c]).isoformat()
                        if c == "ts" and mapping.get(c)
                        else mapping.get(c) for c in pk)] = mapping

        def same(left: Any, right: Any) -> bool:
            if left is None or right is None:
                return left is None and right is None
            if isinstance(left, (int, float)) and isinstance(right, (int, float)):
                return abs(float(left) - float(right)) <= 1e-9
            if isinstance(left, dt.datetime) or isinstance(right, dt.datetime):
                return db.aware(left) == db.aware(right)
            return str(left) == str(right)

        changed = []
        for record in records:
            key = tuple(
                db.aware(record[c]).isoformat() if c == "ts" and record.get(c)
                else record.get(c) for c in pk)
            old = existing.get(key)
            compare = [c for c in cols if c in record]
            if old is None or any(not same(record.get(c), old.get(c)) for c in compare):
                changed.append(record)
        return changed

    def process_bundle(self, bundle: dict[str, Any], run_id: int,
                       engine_name: str) -> dict[str, Any]:
        process_started = time.perf_counter()
        timings: dict[str, float] = dict(bundle.get("timings") or {})
        bundle = self._normalize_bundle(bundle)
        stations = [s for s in bundle["stations"] if s.get("station_id")]
        now = db.utcnow()
        for s in stations:
            s["updated_at"] = now
        phase = time.perf_counter()
        changed_stations = self._changed_records(
            db.stations, stations, ["station_id"], ignore={"updated_at"})
        db.upsert(self.db, db.stations, changed_stations, ["station_id"])
        timings["station_upsert_seconds"] = round(time.perf_counter() - phase, 3)

        # Metadata for every known station, so readings from a partial
        # source still use the right reference/kind.
        with self.db.connect() as conn:
            known_meta = {
                row._mapping["station_id"]: row._mapping
                for row in conn.execute(select(
                    db.stations.c.station_id, db.stations.c.typical_high_m,
                    db.stations.c.source, db.stations.c.value_kind))
            }
        typical = {sid: row["typical_high_m"] for sid, row in known_meta.items()}
        source_of = {sid: row["source"] or "" for sid, row in known_meta.items()}
        kind_of = {sid: str(row["value_kind"] or "level")
                   for sid, row in known_meta.items()}
        for s in stations:
            typical[s["station_id"]] = s.get("typical_high_m")
            source_of[s["station_id"]] = s.get("source", "")
            kind_of[s["station_id"]] = str(s.get("value_kind") or "level")

        phase = time.perf_counter()
        silver_frames: list[pd.DataFrame] = []
        quarantine_rows: list[dict[str, Any]] = []
        if engine_name == "spark":
            silver_frames, quarantine_rows = self._transform_spark(bundle, typical)
        else:
            for sid, items in bundle["readings_by_station"].items():
                if not sid:
                    for item in items:
                        quarantine_rows.append({
                            "source": "unknown", "station_id": "",
                            "ts_raw": str(item.get("dateTime", "")),
                            "reason": "unknown_measure",
                            "payload": str(item)[:1000]})
                    continue
                frame, quar = transform.clean_readings(
                    items, sid, typical.get(sid),
                    source=f"{source_of.get(sid, 'ea')}_readings",
                    value_kind=kind_of.get(sid, "level"))
                if not frame.empty:
                    silver_frames.append(frame)
                quarantine_rows.extend(quar)
        timings["transform_seconds"] = round(time.perf_counter() - phase, 3)

        silver = (pd.concat(silver_frames, ignore_index=True)
                  if silver_frames else pd.DataFrame(
                      columns=["station_id", "ts", "level_m", "flow_cms"]))
        changed_readings = 0
        if not silver.empty:
            silver["ts"] = pd.to_datetime(silver["ts"], utc=True)
            silver = silver.drop_duplicates(subset=["station_id", "ts"], keep="first")
            records = [{"station_id": r.station_id, "ts": r.ts.to_pydatetime(),
                        "level_m": float(r.level_m),
                        "flow_cms": _none_if_nan(getattr(r, "flow_cms", None))}
                       for r in silver.itertuples()]
            phase = time.perf_counter()
            changed = self._changed_records(
                db.readings, records, ["station_id", "ts"])
            changed_readings = len(changed)
            db.upsert(self.db, db.readings, changed, ["station_id", "ts"])
            timings["reading_upsert_seconds"] = round(
                time.perf_counter() - phase, 3)
            self._advance_watermarks(silver, source_of)

        phase = time.perf_counter()
        weather_frames = []
        station_cell: dict[str, str] = {}
        for s in stations:
            if s.get("lat") is not None and s.get("lon") is not None:
                station_cell[s["station_id"]] = ingest.cell_key(s["lat"], s["lon"])
        for cell, entry in bundle["weather"].items():
            frame = transform.clean_weather(
                entry.get("payload") or {}, cell, entry["lat"], entry["long"])
            if not frame.empty:
                weather_frames.append(frame)
        weather_df = (pd.concat(weather_frames, ignore_index=True)
                      if weather_frames else pd.DataFrame(
                          columns=["cell_key", "ts", "precipitation_mm",
                                   "temperature_c", "lat", "lon"]))
        changed_weather = 0
        if not weather_df.empty:
            weather_df["ts"] = pd.to_datetime(weather_df["ts"], utc=True)
            weather_df = weather_df.drop_duplicates(
                subset=["cell_key", "ts"], keep="first")
            if not bundle.get("is_sample"):
                # Stored history already covers rain sums; a refresh
                # only needs recent actuals + near forecast.
                weather_df = weather_df[
                    (weather_df["ts"] >= pd.Timestamp(now - dt.timedelta(hours=72)))
                    & (weather_df["ts"] <= pd.Timestamp(now + dt.timedelta(hours=48)))]
            records = [{
                "cell_key": r.cell_key, "ts": r.ts.to_pydatetime(),
                "precipitation_mm": (None if pd.isna(r.precipitation_mm)
                                     else float(r.precipitation_mm)),
                "temperature_c": (None if pd.isna(r.temperature_c)
                                  else float(r.temperature_c)),
                "lat": float(r.lat), "lon": float(r.lon),
            } for r in weather_df.itertuples()]
            changed = self._changed_records(
                db.weather, records, ["cell_key", "ts"])
            changed_weather = len(changed)
            db.upsert(self.db, db.weather, changed, ["cell_key", "ts"])
        cell_records = [{"station_id": k, "cell_key": v}
                        for k, v in station_cell.items()]
        db.upsert(self.db, db.station_weather,
                  self._changed_records(db.station_weather, cell_records,
                                        ["station_id"]),
                  ["station_id"])
        timings["weather_process_seconds"] = round(time.perf_counter() - phase, 3)

        if quarantine_rows:
            # Idempotent: the same bad row re-fetched in an overlap
            # window is recorded once, not once per cycle.
            with self.db.begin() as conn:
                conn.execute(delete(db.quarantine).where(db.quarantine.c.run_id == run_id))
                existing = {
                    (r._mapping["station_id"], r._mapping["ts_raw"],
                     r._mapping["reason"], r._mapping["payload"])
                    for r in conn.execute(select(db.quarantine).where(
                        db.quarantine.c.station_id.in_(
                            sorted({q["station_id"] for q in quarantine_rows}))))}
                fresh = [q for q in quarantine_rows
                         if (q["station_id"], q.get("ts_raw", ""),
                             q["reason"], q.get("payload", "")) not in existing]
                if fresh:
                    conn.execute(insert(db.quarantine),
                                 [{**q, "run_id": run_id} for q in fresh])

        phase = time.perf_counter()
        if not silver.empty:
            lake_mod.put_parquet(self.lake, "processed", "readings_clean", silver)
        if not weather_df.empty:
            lake_mod.put_parquet(self.lake, "processed", "weather_clean", weather_df)
        if quarantine_rows:
            lake_mod.put_parquet(self.lake, "processed", "quarantine",
                                 pd.DataFrame(quarantine_rows))
        timings["parquet_seconds"] = round(time.perf_counter() - phase, 3)

        phase = time.perf_counter()
        all_stations, all_readings, all_weather, all_cells =             self._load_warehouse_frames(now)
        timings["warehouse_window_seconds"] = round(
            time.perf_counter() - phase, 3)
        phase = time.perf_counter()
        current = transform.build_station_current(
            all_stations, all_readings, all_weather, all_cells, now)
        if not current.empty:
            lake_mod.put_parquet(self.lake, "curated", "station_current", current)
            records = []
            for r in current.itertuples():
                records.append({
                    "station_id": r.station_id,
                    "latest_ts": (r.latest_ts.to_pydatetime()
                                  if pd.notna(r.latest_ts) else None),
                    "latest_level_m": _none_if_nan(r.latest_level_m),
                    "typical_high_m": _none_if_nan(r.typical_high_m),
                    "pct_of_typical_high": _none_if_nan(r.pct_of_typical_high),
                    "rise_m_per_h": _none_if_nan(r.rise_m_per_h),
                    "change_24h_m": _none_if_nan(r.change_24h_m),
                    "rain_24h_mm": _none_if_nan(r.rain_24h_mm),
                    "rain_72h_mm": _none_if_nan(r.rain_72h_mm),
                    "hours_to_typical_high": _none_if_nan(r.hours_to_typical_high),
                    "status": r.status,
                    "latest_flow_cms": _none_if_nan(getattr(r, "latest_flow_cms", None)),
                    "computed_at": now,
                })
            db.upsert(self.db, db.station_current,
                      self._changed_records(db.station_current, records,
                                            ["station_id"],
                                            ignore={"computed_at"}),
                      ["station_id"])
        timings["gold_seconds"] = round(time.perf_counter() - phase, 3)

        phase = time.perf_counter()
        checks, verdict = quality_mod.run_quality_checks(
            all_stations, all_readings, all_weather,
            len(quarantine_rows), bundle.get("bronze_rows", 0), now,
            total_readings=db.count(self.db, db.readings),
            total_weather=db.count(self.db, db.weather))
        for r in bundle.get("source_results", []):
            fetched = sum(len(v) for v in r.readings.values())
            if r.skipped_reason:
                status, detail = "pass", f"{r.country}: {r.skipped_reason}"
            elif not r.ok:
                status, detail = "warn", f"{r.country} failed: {r.error[:200]}"
            elif r.warning:
                status, detail = "warn", f"{r.country}: {r.warning}"
            else:
                countries = sorted({s.get("country") for s in r.stations
                                    if s.get("country")})
                scope = (f"{len(countries)} countries, " if len(countries) > 1 else "")
                status = "pass"
                detail = (f"{r.country}: {scope}{len(r.stations)} stations, "
                          f"{fetched} readings")
            checks.append({
                "check_name": f"source_{r.key}", "status": status,
                "detail": detail, "value": float(len(r.stations)),
            })
        if any(c["status"] == "warn" for c in checks) and verdict == "pass":
            verdict = "warn"
        with self.db.begin() as conn:
            conn.execute(delete(db.quality_checks).where(db.quality_checks.c.run_id == run_id))
            conn.execute(insert(db.quality_checks),
                         [{**c, "run_id": run_id} for c in checks])
        self._record_source_health(
            run_id, bundle.get("source_results", []),
            bundle.get("health_checked_at") or now)
        timings["quality_health_seconds"] = round(
            time.perf_counter() - phase, 3)

        phase = time.perf_counter()
        fired = alerts_mod.evaluate_alerts(current, all_stations, now)
        alert_result = alerts_mod.persist_alerts(self.db, fired, now)
        timings["alert_seconds"] = round(time.perf_counter() - phase, 3)
        timings["process_seconds"] = round(time.perf_counter() - process_started, 3)
        self.timings.update(timings)

        return {
            "bronze": int(bundle.get("bronze_rows", 0)),
            "silver": int(len(silver)),
            "quarantine": len(quarantine_rows),
            "gold": int(len(current)),
            "verdict": verdict,
            "checks": checks,
            "alerts": alert_result,
            "stations": len(stations),
            "changed": {
                "stations": len(changed_stations),
                "readings": changed_readings,
                "weather": changed_weather,
            },
            "weather_status": bundle.get("weather_status", ""),
            "weather_checked": bool(bundle.get("weather_checked")),
            "checked_sources": bundle.get("checked_sources", []),
            "smart_cadence": bool(bundle.get("smart_cadence",
                                             CONFIG.smart_cadence)),
            "timings": timings,
            "sources": [{
                "key": r.key, "country": r.country, "ok": r.ok,
                "status": ("skipped" if r.skipped_reason else
                           "failed" if not r.ok else
                           "degraded" if r.warning else "ok"),
                "stations": len(r.stations),
                "readings": sum(len(v) for v in r.readings.values()),
                "error": r.error, "warning": r.warning,
                "skipped_reason": r.skipped_reason,
                "checked_at": (r.checked_at.isoformat()
                               if r.checked_at else None),
                "rate_limited": bool(r.rate_limited),
                "duration_seconds": r.duration_seconds,
            } for r in bundle.get("source_results", [])],
        }

    def _transform_spark(self, bundle, typical):
        from pipeline.spark_jobs import clean_readings_spark, get_spark

        spark = get_spark()
        raw_rows: list[dict[str, Any]] = []
        for sid, items in bundle["readings_by_station"].items():
            for item in items:
                raw_rows.append({"station_id": sid, "dateTime": item.get("dateTime"),
                                 "value": item.get("value")})
        clean_df, quar_df = clean_readings_spark(
            spark, raw_rows, typical, CONFIG.spike_jump_m)
        silver = clean_df.toPandas()
        if "flow_cms" not in silver.columns:
            silver["flow_cms"] = None
        quarantine_rows = [{
            "source": "spark", "station_id": r["station_id"],
            "ts_raw": str(r["ts_raw"] or ""), "reason": r["reason"], "payload": "",
        } for r in quar_df.collect()]
        return [silver], quarantine_rows

    # ------------------------------------------------------------ helpers
    def _known_station_ids(self) -> list[str]:
        with self.db.connect() as conn:
            return [r[0] for r in conn.execute(select(db.stations.c.station_id))]

    def _watermarks(self) -> dict[str, dt.datetime]:
        with self.db.connect() as conn:
            return {r._mapping["source_key"]: db.aware(r._mapping["watermark_ts"])
                    for r in conn.execute(select(db.watermarks))}

    def _advance_watermarks(self, silver: pd.DataFrame,
                            source_of: dict[str, str]) -> None:
        records = []
        for sid, group in silver.groupby("station_id"):
            records.append({
                "source_key": f"{source_of.get(str(sid), 'ea')}:{sid}",
                "watermark_ts": group["ts"].max().to_pydatetime(),
                "updated_at": db.utcnow(),
            })
        db.upsert(self.db, db.watermarks, records, ["source_key"])

    def _load_warehouse_frames(self, now: dt.datetime | None = None):
        """Recent window only — gold/quality never need all history.

        Readings: last 8 days (rise, 24h change, stuck, freshness),
        plus the latest row for any station older than that so stale
        gauges still show their last good value. Weather: last 5 days
        through the near forecast for 24/72h rain sums.
        """
        now = now or db.utcnow()
        reading_cutoff = now - dt.timedelta(days=8)
        weather_cutoff = now - dt.timedelta(days=5)
        weather_until = now + dt.timedelta(days=3)
        with self.db.connect() as conn:
            stations_df = pd.read_sql_query(select(db.stations), conn)
            readings_df = pd.read_sql_query(
                select(db.readings).where(db.readings.c.ts >= reading_cutoff),
                conn)
            present = set(readings_df["station_id"]) if not readings_df.empty else set()
            all_ids = (stations_df["station_id"].tolist()
                       if not stations_df.empty else [])
            missing = [sid for sid in all_ids if sid not in present]
            if missing:
                latest = (select(db.readings.c.station_id,
                                 func.max(db.readings.c.ts).label("latest_ts"))
                          .where(db.readings.c.station_id.in_(missing))
                          .group_by(db.readings.c.station_id).subquery())
                extra = pd.read_sql_query(
                    select(db.readings).join(
                        latest,
                        (db.readings.c.station_id == latest.c.station_id)
                        & (db.readings.c.ts == latest.c.latest_ts)), conn)
                if not extra.empty:
                    readings_df = pd.concat([readings_df, extra],
                                            ignore_index=True)
            weather_df = pd.read_sql_query(
                select(db.weather).where(
                    db.weather.c.ts >= weather_cutoff,
                    db.weather.c.ts <= weather_until), conn)
            cells = {r._mapping["station_id"]: r._mapping["cell_key"]
                     for r in conn.execute(select(db.station_weather))}
        if not readings_df.empty:
            readings_df["ts"] = pd.to_datetime(readings_df["ts"], utc=True)
        if not weather_df.empty:
            weather_df["ts"] = pd.to_datetime(weather_df["ts"], utc=True)
        return stations_df, readings_df, weather_df, cells

    # ------------------------------------------------------------- public
    def run_all(self, trigger: str = "manual", use_sample: bool = False,
                since: dt.datetime | None = None) -> dict[str, Any]:
        started = time.perf_counter()
        self.timings = {}
        engine_name, engine_note = choose_engine()
        run_id = self._start_run(trigger, engine_name)
        try:
            bundle = self.load_sample_bundle() if use_sample else self.fetch_live(since=since)
            result = self.process_bundle(bundle, run_id, engine_name)
            duration = round(time.perf_counter() - started, 3)
            result["duration_seconds"] = duration
            result.setdefault("timings", {})["total_seconds"] = duration
            checked = [x for x in result["sources"] if x["status"] != "skipped"]
            ok_sources = [x for x in checked if x["ok"]]
            failed = [x for x in checked if not x["ok"]]
            skipped = [x for x in result["sources"] if x["status"] == "skipped"]
            degraded = [x for x in checked if x["status"] == "degraded"]
            stored_stations = db.count(self.db, db.stations)
            if not use_sample and checked and not ok_sources and not stored_stations:
                plain = ("No river source could be reached this time (network "
                         "or sources down). Automation will retry on schedule.")
                self._finish_run(run_id, "failed", result, "fail", plain)
                raise FetchError(plain)
            status = "degraded" if failed or degraded else "success"
            message = (
                f"{'Sample data loaded' if use_sample else 'Live run complete'}: "
                f"{result['stations']} gauges from {len(ok_sources)} checked sources, "
                f"{result['silver']:,} clean readings, "
                f"{result['quarantine']} quarantined, "
                f"quality {result['verdict']}, engine {engine_name}, "
                f"{duration:.1f}s."
                + (f" Slow-publishing sources not due this cycle: "
                   f"{', '.join(x['country'] for x in skipped)}."
                   if skipped else "")
                + (f" Could not reach: {', '.join(x['country'] for x in failed)} "
                   f"(last good data kept for those)." if failed else ""))
            self._finish_run(run_id, status, result, result["verdict"], message)
            log.info("run %s %s: %s", run_id, status, message)
            return {"run_id": run_id, "status": status, "engine": engine_name,
                    **result}
        except FetchError:
            raise
        except Exception as exc:
            plain = ("The pipeline run hit an unexpected problem and stopped. "
                     "Your existing data is untouched and still shown; "
                     "automation will retry on schedule.")
            self._finish_run(run_id, "failed", {}, "fail", plain)
            log.exception("run %s failed", run_id)
            raise FetchError(plain) from exc

    def status(self) -> dict[str, Any]:
        with self.db.connect() as conn:
            last = conn.execute(
                select(db.pipeline_runs).order_by(db.pipeline_runs.c.id.desc()).limit(1)
            ).first()
            counts = {
                "stations": db.count(self.db, db.stations),
                "readings": db.count(self.db, db.readings),
                "weather_rows": db.count(self.db, db.weather),
                "active_alerts": int(conn.execute(
                    select(func.count()).select_from(db.alerts)
                    .where(db.alerts.c.active == True)  # noqa: E712
                ).scalar() or 0),
            }
        return {"last_run": db.rows_as_dicts([last])[0] if last else None, **counts}


def _none_if_nan(value: Any) -> float | None:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return float(value)


def plain_source_error(country: str, exc: Exception) -> str:
    """Plain-words per-source failure for the dashboard. Full detail
    stays in the server log."""
    if isinstance(exc, FetchError):
        return f"{country}: {exc}. Last good data kept."
    return (f"{country}: the source could not be read this time. "
            "Last good data kept.")
