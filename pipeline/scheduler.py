"""Built-in automation: fixed-cadence pipeline runs from server start.

The default cycle is every 3 minutes. Ticks are anchored to a cadence
rather than "interval after the previous run finishes", so a 60-second
run still checks again 3 minutes after the previous tick. If a run is
still going at a tick, that tick is skipped (never queued, never
overlapping) and the dashboard says so in plain words. Airflow DAGs
remain the production orchestration option.
"""
from __future__ import annotations

import datetime as dt
import logging
import threading
import time
from typing import Any

from app.config import CONFIG

log = logging.getLogger("floodwatch.scheduler")


class Scheduler:
    def __init__(self, runner_factory, interval_seconds: int | None = None,
                 first_delay_seconds: int | None = None):
        self._factory = runner_factory
        self.interval = interval_seconds or CONFIG.scheduler_interval
        self.first_delay = (CONFIG.scheduler_first_delay_seconds
                            if first_delay_seconds is None else first_delay_seconds)
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self.paused = False
        self.running_now = False
        self.last_run_at: dt.datetime | None = None
        self.last_started_at: dt.datetime | None = None
        self.last_duration_seconds: float | None = None
        self.last_result: dict[str, Any] | None = None
        self.last_error = ""
        self.last_message = ""
        self._starting = False
        self.next_run_at: dt.datetime | None = None
        self.run_count = 0
        self.skipped_ticks = 0
        self.last_skip_at: dt.datetime | None = None
        self.last_skip_message = ""

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self.next_run_at = dt.datetime.now(dt.timezone.utc) + dt.timedelta(
            seconds=self.first_delay)
        self._thread = threading.Thread(target=self._loop, daemon=True,
                                        name="floodwatch-scheduler")
        self._thread.start()
        log.info("scheduler started: first run in %ss, then every %ss",
                 self.first_delay, self.interval)

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()

    def pause(self) -> None:
        self.paused = True
        self._wake.set()

    def resume(self) -> None:
        self.paused = False
        self.next_run_at = dt.datetime.now(dt.timezone.utc) + dt.timedelta(
            seconds=self.interval)
        self._wake.set()

    def trigger_now(self) -> bool:
        """Start a run immediately (manual button). False if one is
        already running or starting — the check-and-set is atomic so
        a double-click can never start two runs or look like an error."""
        with self._lock:
            if self.running_now or self._starting:
                return False
            self._starting = True
        threading.Thread(target=self._run_once, args=("dashboard",),
                         daemon=True, name="floodwatch-manual").start()
        return True

    def _record_skip(self, count: int = 1) -> None:
        if count <= 0:
            return
        self.skipped_ticks += count
        self.last_skip_at = dt.datetime.now(dt.timezone.utc)
        self.last_skip_message = (
            "A scheduled check was skipped because the previous run was "
            "still going. Runs never overlap; the next check is on schedule.")
        log.info("skipped %s scheduler tick(s): previous run still going", count)

    def _loop(self) -> None:
        while not self._stop.is_set():
            if self.paused or self.next_run_at is None:
                self._wake.wait(timeout=1)
                self._wake.clear()
                continue
            wait = (self.next_run_at
                    - dt.datetime.now(dt.timezone.utc)).total_seconds()
            if wait > 0:
                self._wake.wait(timeout=wait)
                self._wake.clear()
                continue
            if self._stop.is_set():
                break
            due = self.next_run_at
            if self.paused:
                continue
            started = self._run_once("scheduled")
            if not started:
                self._record_skip(1)
            now = dt.datetime.now(dt.timezone.utc)
            next_due = due + dt.timedelta(seconds=self.interval)
            missed = 0
            while next_due <= now:
                missed += 1
                next_due += dt.timedelta(seconds=self.interval)
            if started:
                self._record_skip(missed)
            self.next_run_at = next_due

    def _run_once(self, trigger: str) -> bool:
        with self._lock:
            if self.running_now:
                self._starting = False
                log.info("pipeline run already in progress; skipping %s", trigger)
                return False
            self.running_now = True
            self._starting = False
        started = time.perf_counter()
        self.last_started_at = dt.datetime.now(dt.timezone.utc)
        try:
            result = self._factory().run_all(trigger)
            self.last_duration_seconds = round(
                float(result.get("duration_seconds")
                      or (time.perf_counter() - started)), 3)
            self.last_result = {k: result.get(k) for k in
                                ("run_id", "status", "bronze", "silver",
                                 "quarantine", "gold", "verdict", "stations",
                                 "duration_seconds", "timings", "changed",
                                 "weather_status", "weather_checked",
                                 "checked_sources", "smart_cadence",
                                 "sources")}
            self.last_error = ""
            self.last_message = (
                f"Last run complete in {self.last_duration_seconds:.1f}s: "
                f"{result.get('stations', 0)} gauges, "
                f"{result.get('silver', 0):,} clean readings.")
            self.run_count += 1
            return True
        except Exception as exc:
            self.last_duration_seconds = round(time.perf_counter() - started, 3)
            self.last_error = (
                str(exc)[:300] if exc.__class__.__name__ == "FetchError" else
                "The last run hit an unexpected problem and stopped. "
                "Showing last good data; automation will retry.")
            log.warning("scheduled run failed: %s", exc)
            return True
        finally:
            self.last_run_at = dt.datetime.now(dt.timezone.utc)
            with self._lock:
                self.running_now = False

    def state(self) -> dict[str, Any]:
        def iso(v):
            return v.isoformat() if v else None
        enabled_sources = [k.strip().lower() for k in
                           CONFIG.sources.split(",") if k.strip()]
        return {
            "enabled": CONFIG.scheduler_enabled,
            # Default rule: everything checked every cycle. Smart
            # cadence is an explicit opt-in escape hatch only.
            "smart_cadence": bool(CONFIG.smart_cadence),
            "check_everything_every_cycle": not CONFIG.smart_cadence,
            "checked_sources": enabled_sources,
            "weather_checked_every_cycle": not CONFIG.smart_cadence,
            "check_scope_label": (
                "Smart cadence on: slow-publishing sources and rainfall "
                "are checked less often."
                if CONFIG.smart_cadence else
                "Everything is checked every cycle — every enabled "
                "river source and rainfall."),
            "paused": self.paused,
            "running_now": self.running_now,
            "interval_seconds": self.interval,
            "last_run_at": iso(self.last_run_at),
            "last_started_at": iso(self.last_started_at),
            "last_duration_seconds": self.last_duration_seconds,
            "next_run_at": iso(self.next_run_at) if not self.paused else None,
            "run_count": self.run_count,
            "skipped_ticks": self.skipped_ticks,
            "last_skip_at": iso(self.last_skip_at),
            "last_skip_message": self.last_skip_message,
            "last_result": self.last_result,
            "last_error": self.last_error,
            "last_message": self.last_message,
        }
