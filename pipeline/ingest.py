"""Ingestion: raw extraction from public APIs with retry + incremental loading.

Sources (both free, no key, raw/untouched):
- River gauges: UK Environment Agency flood-monitoring API
  (real gauge stations, water level every 15 minutes, published
  typical-range levels per station). India's CWC flood portal was the
  first choice but geo-blocks non-Indian IPs and has no documented
  public API, so it cannot be verified or shipped honestly; the source
  adapter interface below is where a CWC adapter plugs in later.
- Rainfall + weather: Open-Meteo forecast API (hourly precipitation
  and temperature, past days + forecast, per gauge location).
"""
from __future__ import annotations

import datetime as dt
import logging
import random
import threading
import time
from typing import Any

import requests

from app.config import CONFIG

log = logging.getLogger("floodwatch.ingest")

SESSION = requests.Session()
SESSION.headers["User-Agent"] = "FloodWatch/0.1 (localhost data pipeline; polite polling)"
SESSION.headers["Accept-Encoding"] = "gzip, deflate"
_adapter = requests.adapters.HTTPAdapter(pool_connections=32, pool_maxsize=64)
SESSION.mount("https://", _adapter)
SESSION.mount("http://", _adapter)


class FetchError(RuntimeError):
    pass


# Fourteen sources fetching in parallel, each with its own station
# pool, can otherwise fire 80+ simultaneous requests. Measured live
# (2026-12-27): single requests to EA/USGS/Pegelonline answer in
# 0.3-3s, while the same requests in an unbounded burst time out
# through the network path. A global cap keeps total concurrency at
# a level agencies (and home connections) actually sustain; queued
# requests then succeed instead of timing out and retrying.
_REQUEST_SEMAPHORE = threading.BoundedSemaphore(
    max(2, int(__import__('os').environ.get('MAX_CONCURRENT_REQUESTS', '10'))))


def _get(url: str, params: dict[str, Any] | None, timeout: float):
    with _REQUEST_SEMAPHORE:
        return SESSION.get(url, params=params, timeout=timeout)


def _bounded_timeout(timeout: int | float | None) -> float:
    cap = max(1, CONFIG.request_timeout_seconds)
    return float(cap if timeout is None else min(timeout, cap))


RATE_LIMIT_MESSAGE = "the source asked us to slow down (rate limit)"


def _retry_after_seconds(resp) -> float | None:
    """Parse Retry-After (seconds or HTTP date); None if absent/bad."""
    raw = (getattr(resp, "headers", {}) or {}).get("Retry-After")
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except (TypeError, ValueError):
        pass
    try:
        import email.utils
        when = email.utils.parsedate_to_datetime(str(raw))
        if when is not None:
            if when.tzinfo is None:
                when = when.replace(tzinfo=dt.timezone.utc)
            return max(0.0, (when - dt.datetime.now(dt.timezone.utc))
                       .total_seconds())
    except Exception:
        pass
    return None


def _retry_wait(attempt: int, resp=None) -> float | None:
    """Seconds to wait before retrying, or None = do not retry now.

    HTTP 429 honours Retry-After: a short wait is slept through with
    jitter; a long one is NOT retried inside this cycle — the source
    degrades honestly and is checked again next cycle.
    """
    if resp is not None and getattr(resp, "status_code", None) == 429:
        asked = _retry_after_seconds(resp)
        if asked is not None and asked > 10:
            return None
        base = asked if asked is not None else min(8.0, 1.0 * (2 ** attempt))
        return base + random.uniform(0, 0.5)
    return min(4.0, 0.5 * (2 ** attempt)) + random.uniform(0, 0.5)


def fetch_json(url: str, params: dict[str, Any] | None = None,
               timeout: int = 45, retries: int | None = None) -> Any:
    """GET JSON with short exponential-backoff retries.

    The timeout is capped by config so one slow agency cannot consume
    a whole 3-minute cycle through repeated long waits.
    """
    attempts = max(1, CONFIG.max_retries if retries is None else retries)
    bounded = _bounded_timeout(timeout)
    last = ""
    for attempt in range(attempts):
        resp = None
        try:
            resp = _get(url, params, bounded)
            if resp.status_code == 200:
                return resp.json()
            last = f"HTTP {resp.status_code}"
            if resp.status_code in (400, 401, 403, 404):
                break  # retrying will not fix these
            if resp.status_code == 429:
                last = RATE_LIMIT_MESSAGE
        except requests.RequestException as exc:
            last = plain_fetch_problem(exc)
        if attempt == attempts - 1:
            break
        wait = _retry_wait(attempt, resp)
        if wait is None:
            break  # rate-limited for longer than this cycle allows
        log.warning("fetch failed (%s); retrying in %ss", last, wait)
        time.sleep(wait)
    raise FetchError(last or "fetch failed")


def plain_fetch_problem(exc: Exception) -> str:
    """Plain-words description of a network problem (never a traceback
    or raw exception dump in the dashboard)."""
    name = type(exc).__name__
    if "Timeout" in name:
        return "the source took too long to answer (timeout)"
    if "SSL" in name or "Certificate" in name:
        return "a secure-connection (SSL) problem reaching the source"
    if "Connection" in name or "Proxy" in name:
        return "could not connect (network or the source is down)"
    return "the source could not be reached"


def _polite() -> None:
    if CONFIG.request_delay_seconds > 0:
        time.sleep(CONFIG.request_delay_seconds)


# ---------------------------------------------------------------- EA gauges
def ea_station_list() -> dict[str, Any]:
    return fetch_json(
        f"{CONFIG.ea_base_url}/id/stations",
        params={"parameter": "level", "_limit": 5000},
        timeout=15, retries=1,
    )


def ea_station_detail(ref: str) -> dict[str, Any]:
    return fetch_json(f"{CONFIG.ea_base_url}/id/stations/{ref}",
                      timeout=20, retries=1)


def ea_readings(measure_id: str, since: dt.datetime) -> dict[str, Any]:
    return fetch_json(
        f"{CONFIG.ea_base_url}/id/measures/{measure_id}/readings",
        params={
            "since": since.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "_sorted": "",
            "_limit": 10000,
        },
        # Measured live 2026-12-27: a single EA readings request took
        # 21.6s. A 12s timeout x2 retries could never succeed on a
        # slow path; one patient attempt inside a longer source
        # deadline succeeds instead of timing out twice.
        timeout=25, retries=1,
    )


def level_measure(station: dict[str, Any]) -> dict[str, Any] | None:
    measures = station.get("measures") or []
    if isinstance(measures, dict):
        measures = [measures]
    levels = [m for m in measures if m.get("parameter") == "level"]
    if not levels:
        return None
    # Prefer a measure that is actually reporting, then plain stage.
    reporting = [m for m in levels if m.get("latestReading")]
    pool = reporting or levels
    stage = [m for m in pool if m.get("qualifier") == "Stage"]
    return (stage or pool)[0]


def measure_id(measure: dict[str, Any]) -> str:
    return str(measure.get("@id", "")).rstrip("/").split("/")[-1]


def discover_station_refs(limit: int) -> list[str]:
    """Pick active river stations spread across catchments."""
    payload = ea_station_list()
    cands = []
    for s in payload.get("items", []):
        if "statusActive" not in str(s.get("status", "")):
            continue
        if not s.get("riverName") or not s.get("label") or not s.get("lat"):
            continue
        if level_measure(s) is None:
            continue
        cands.append(s)
    cands.sort(key=lambda s: (str(s.get("catchmentName") or ""), str(s.get("label") or "")))
    if not cands:
        return []
    step = max(1, len(cands) // max(1, limit))
    return [s["stationReference"] for s in cands[::step][:limit]]


# ------------------------------------------------------------- Open-Meteo
def openmeteo_weather(lat: float, lon: float, past_days: int = 7) -> dict[str, Any]:
    return fetch_json(
        CONFIG.openmeteo_url,
        params={
            "latitude": lat,
            "longitude": lon,
            "hourly": "precipitation,temperature_2m",
            "past_days": past_days,
            "forecast_days": 2,
            "timezone": "UTC",
        },
    )


def openmeteo_weather_batch(cells: list[tuple[float, float]],
                            past_days: int = 1) -> list[dict[str, Any]]:
    """Fetch many weather cells in one Open-Meteo request.

    Open-Meteo accepts comma-separated coordinates and returns one
    object per location. This replaces ~200 individual requests with
    a handful of batched calls.
    """
    if not cells:
        return []
    payload = fetch_json(
        CONFIG.openmeteo_url,
        params={
            "latitude": ",".join(str(lat) for lat, _ in cells),
            "longitude": ",".join(str(lon) for _, lon in cells),
            "hourly": "precipitation,temperature_2m",
            "past_days": past_days,
            "forecast_days": 2,
            "timezone": "UTC",
        },
        timeout=20,
    )
    blocks = payload if isinstance(payload, list) else [payload]
    if len(blocks) != len(cells):
        raise FetchError("weather service returned an incomplete batch")
    return blocks


def cell_key(lat: float, lon: float) -> str:
    return f"{round(lat, 1)},{round(lon, 1)}"


def fetch_text(url: str, params: dict[str, Any] | None = None,
               timeout: int = 60, retries: int | None = None) -> str:
    """GET text (CSV/XML) with the same bounded retry policy."""
    attempts = max(1, CONFIG.max_retries if retries is None else retries)
    bounded = _bounded_timeout(timeout)
    last = ""
    for attempt in range(attempts):
        resp = None
        try:
            resp = _get(url, params, bounded)
            if resp.status_code == 200:
                return resp.text
            last = f"HTTP {resp.status_code}"
            if resp.status_code in (400, 401, 403, 404):
                break
            if resp.status_code == 429:
                last = RATE_LIMIT_MESSAGE
        except requests.RequestException as exc:
            last = plain_fetch_problem(exc)
        if attempt == attempts - 1:
            break
        wait = _retry_wait(attempt, resp)
        if wait is None:
            break  # rate-limited for longer than this cycle allows
        log.warning("fetch failed (%s); retrying in %ss", last, wait)
        time.sleep(wait)
    raise FetchError(last or "fetch failed")
