"""Worldwide river-gauge source adapters.

Every adapter fetches RAW public data and normalises it into one
unified shape (station record + reading items in metres / m3/s, UTC).
Reference levels are carried only where the source publishes them;
nothing is invented. One source failing never blocks the others —
the runner records per-source health.

Verified live from the build environment (2026-12-27):
- ea  United Kingdom  UK Environment Agency flood-monitoring API
- ie  Ireland         OPW waterlevel.ie (latest GeoJSON + month CSV)
- de  Germany         Pegelonline (WSV) REST API
- us  United States   USGS Water Services instantaneous values
- ca  Canada          Environment and Climate Change Canada GeoMet
- au  Australia       Bureau of Meteorology KiWIS water data
- br  Brazil          ANA telemetria (ServiceANA)
Added 2026-12-27 (all verified live): Thailand ThaiWater/HII,
Poland IMGW-PIB, Czechia CHMI, Finland SYKE, Sweden SMHI (measured
discharge), New Zealand GWRC Hilltop, plus GloFAS modelled discharge
via Open-Meteo for major rivers without an open gauge feed (Africa
and Asia's great rivers) — labelled modelled, never as gauges.
Not shipped (could not verify): India CWC (geo-blocked, no public
API), Bangladesh FFWC (403 security header), France Hub'Eau (403),
Netherlands Rijkswaterstaat (endpoint moved), South Africa DWS
(403), Norway NVE HydAPI (API key required). The adapter interface
is where they plug in when a machine-readable route exists.
Antarctica has no rivers or gauges.
"""
from __future__ import annotations

import datetime as dt
import logging
import re
import threading
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable

from app.config import CONFIG
from pipeline import ingest
from pipeline.ingest import FetchError, fetch_json, fetch_text
from pipeline import names as names_mod
from pipeline.transform import clean_text

log = logging.getLogger("floodwatch.sources")

FT_TO_M = 0.3048
CFS_TO_CMS = 0.028316846592


@dataclass
class SourceResult:
    key: str
    country: str
    continent: str
    stations: list[dict[str, Any]] = field(default_factory=list)
    readings: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    raw: list[tuple[str, Any, int]] = field(default_factory=list)  # name, payload, rows
    bronze_rows: int = 0
    error: str = ""
    # Partial success: some stations/chunks failed, usable data arrived.
    warning: str = ""
    # Slow source intentionally not checked this cycle. Only used when
    # SMART_CADENCE=true; by default every source is checked each cycle.
    skipped_reason: str = ""
    duration_seconds: float | None = None
    # When this source was actually attempted (start of its check).
    checked_at: dt.datetime | None = None
    # Agency asked us to slow down (HTTP 429): do not retry in-cycle;
    # it is checked again next cycle, never dropped from rotation.
    rate_limited: bool = False

    @property
    def ok(self) -> bool:
        return not self.error

    @property
    def checked(self) -> bool:
        return not self.skipped_reason


# Station metadata (catalogues, series ids, site lists) changes slowly.
# Caching it in-process for a few hours removes repeated catalogue
# downloads from every 3-minute cycle; readings are never cached.
_METADATA_CACHE: dict[str, tuple[float, Any]] = {}
_METADATA_LOCK = threading.Lock()
METADATA_TTL_SECONDS = 6 * 3600


def _cached_metadata(key: str, loader: Callable[[], Any],
                     ttl: int = METADATA_TTL_SECONDS) -> Any:
    now = time.monotonic()
    with _METADATA_LOCK:
        hit = _METADATA_CACHE.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = loader()
    with _METADATA_LOCK:
        _METADATA_CACHE[key] = (now, value)
    return value


def _parallel(items: list[Any], fn: Callable[[Any], Any],
              max_workers: int = 6) -> list[Any]:
    if not items:
        return []
    with ThreadPoolExecutor(max_workers=min(max_workers, len(items))) as pool:
        return list(pool.map(fn, items))


def _station(**kw: Any) -> dict[str, Any]:
    base = {
        "station_id": "", "name": "", "river": "", "catchment": "", "town": "",
        "region": "", "lat": None, "lon": None, "typical_low_m": None,
        "typical_high_m": None, "max_on_record_m": None, "datum_m": None,
        "source": "", "country": "", "continent": "", "timezone": "UTC",
        "reference_label": "", "warning_m": None, "danger_m": None,
        "attribution": "", "value_kind": "level", "measure_id": "",
        "name_original": "",
    }
    base.update(kw)
    # Understandable English display labels everywhere: English river
    # forms, translated generic descriptors, no Thai-script primaries.
    base["river"] = names_mod.english_river(base.get("river"),
                                            base.get("catchment"))
    base["catchment"] = names_mod.english_label(base.get("catchment"))
    base["name"] = names_mod.english_label(base.get("name"))
    base["region"] = names_mod.english_label(base.get("region"))
    if names_mod.has_thai(base["name"]):
        base["name_original"] = base["name_original"] or base["name"]
        known = names_mod.THAI_STATION_ENGLISH.get(base["station_id"])
        base["name"] = known[0] if known else (
            f"{base['river']} gauge, Thailand" if base["river"]
            else "Thailand gauge")
    return base


def _num(value: Any) -> float | None:
    try:
        if value is None or value == "":
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


# ------------------------------------------------------------------- UK EA
def fetch_ea(since: dt.datetime, known_refs: list[str],
             limit: int,
             station_since: dict[str, dt.datetime] | None = None,
             known_metadata: dict[str, dict[str, Any]] | None = None) -> SourceResult:
    """UK Environment Agency. Station ids keep their original plain
    reference form so existing local data survives the upgrade.

    Station details are metadata-cached; readings use each gauge's own
    watermark so a 3-minute cycle asks only for new 15-minute values.
    One gauge failing never sinks the country.
    """
    res = SourceResult("ea", "United Kingdom", "Europe")
    refs = known_refs or ingest.discover_station_refs(max(limit, 22))
    station_since = station_since or {}
    known_metadata = known_metadata or {}

    def one(ref: str):
        known = known_metadata.get(ref) or {}
        try:
            if known.get("measure_id") and known.get("name"):
                # Known gauge: stored metadata + persisted measure id
                # means one readings request, no detail discovery.
                try:
                    payload = ingest.ea_readings(
                        known["measure_id"], station_since.get(ref, since))
                    return ref, None, payload, ""
                except FetchError:
                    log.warning("EA measure for %s failed; rediscovering", ref)
            detail = _cached_metadata(
                f"ea-detail:{ref}",
                lambda: ingest.ea_station_detail(ref)["items"])
            measure = ingest.level_measure(detail)
            payload = None
            if measure is not None:
                payload = ingest.ea_readings(
                    ingest.measure_id(measure), station_since.get(ref, since))
            return ref, detail, payload, ""
        except Exception as exc:  # per-gauge isolation
            log.warning("EA gauge %s failed: %s", ref, exc)
            return ref, None, None, ingest.plain_fetch_problem(exc) \
                if not isinstance(exc, FetchError) else str(exc)

    results = _parallel(refs, one, max_workers=5)
    failures = 0
    from pipeline.transform import station_record
    for ref, detail, payload, error in results:
        if detail is None and payload is None:
            failures += 1
            continue
        if detail is not None:
            rec = station_record(detail)
        else:
            rec = {k: v for k, v in (known_metadata.get(ref) or {}).items()
                   if k != "updated_at"}
        if not rec["station_id"]:
            continue
        res.stations.append(rec)
        items = []
        for item in (payload or {}).get("items", []):
            items.append({"dateTime": item.get("dateTime"),
                          "value": item.get("value"), "flow_cms": None})
        res.readings[rec["station_id"]] = items
        res.bronze_rows += len(items)
        if payload is not None:
            res.raw.append((f"readings_{ref}", payload, len(items)))
    empty = sum(1 for items in res.readings.values() if not items)
    if failures or empty >= max(2, len(res.stations) // 4):
        res.warning = (f"{failures + empty} UK gauge(s) sent no new reading "
                       "this cycle; their last good data is kept.")
    elif failures and not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# ------------------------------------------------------------------ Ireland
IE_DEFAULTS = 14


def parse_ireland_latest(payload: dict[str, Any]) -> list[dict[str, Any]]:
    out = []
    for feat in payload.get("features", []):
        props = feat.get("properties") or {}
        coords = (feat.get("geometry") or {}).get("coordinates") or [None, None]
        if props.get("sensor_ref") != "0001" or coords[0] is None:
            continue
        out.append({
            "ref": str(props.get("station_ref", "")),
            "name": clean_text(props.get("station_name")),
            "region_id": props.get("region_id"),
            "lat": _num(coords[1]), "lon": _num(coords[0]),
            "csv_file": props.get("csv_file") or "",
            "latest_ts": props.get("datetime") or "",
            "latest_value": _num(props.get("value")),
        })
    return out


def parse_ireland_csv(text: str) -> list[dict[str, Any]]:
    items = []
    for line in text.splitlines()[1:]:
        parts = line.strip().split(",")
        if len(parts) < 2:
            continue
        items.append({"dateTime": parts[0].replace(" ", "T") + "Z",
                      "value": _num(parts[1]), "flow_cms": None})
    return items


def fetch_ie(since: dt.datetime, limit: int) -> SourceResult:
    res = SourceResult("ie", "Ireland", "Europe")
    payload = _cached_metadata(
        "ie-latest", lambda: fetch_json("https://waterlevel.ie/geojson/latest/", timeout=20, retries=2),
        ttl=600)
    cands = parse_ireland_latest(payload)
    cands.sort(key=lambda s: (str(s["region_id"]), s["name"]))
    step = max(1, len(cands) // max(1, limit))
    chosen = cands[::step][:limit]
    since_text = since.strftime("%Y-%m-%dT%H:%M:%SZ")

    def one(st):
        items: list[dict[str, Any]] = []
        raw = None
        if st["csv_file"]:
            try:
                text = fetch_text(f"https://waterlevel.ie{st['csv_file']}",
                                  timeout=12, retries=2)
                raw = (f"month_{st['ref']}", text, text.count("\n"))
                items = [i for i in parse_ireland_csv(text)
                         if i["dateTime"] >= since_text]
            except FetchError as exc:
                log.warning("Ireland CSV failed for %s: %s", st["ref"], exc)
        if not items and st.get("latest_ts") and st.get("latest_value") is not None:
            # The latest-values feed already carries this gauge's newest
            # reading; use it rather than showing an empty gauge when
            # the month CSV is slow on a home connection.
            stamp = str(st["latest_ts"])
            if not stamp.endswith("Z"):
                stamp += "Z"
            if stamp >= since_text:
                items = [{"dateTime": stamp, "value": st["latest_value"],
                          "flow_cms": None}]
        return st, items, raw

    for st, items, raw in _parallel(chosen, one, max_workers=4):
        sid = f"ie:{st['ref']}"
        if raw:
            res.raw.append(raw)
        res.stations.append(_station(
            station_id=sid, name=st["name"], river="", catchment="",
            region=f"OPW region {st['region_id']}", lat=st["lat"], lon=st["lon"],
            source="ie", country="Ireland", continent="Europe",
            timezone="Europe/Dublin",
            attribution="OPW waterlevel.ie (Ireland)"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
    empty = sum(1 for items in res.readings.values() if not items)
    if empty >= max(2, len(res.stations) // 4):
        res.warning = (f"{empty} Irish gauge(s) sent no new reading this "
                       "cycle; their last good data is kept.")
    if not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# ------------------------------------------------------------------ Germany
DE_RIVERS = ["RHEIN", "ELBE", "DONAU", "WESER", "ODER", "MOSEL",
             "NECKAR", "MAIN", "EMS", "LAHN", "SAALE", "HAVEL"]


def parse_pegel_stations(payload: list[dict[str, Any]],
                         limit: int) -> list[dict[str, Any]]:
    by_river: dict[str, list[dict[str, Any]]] = {}
    for s in payload:
        water = (s.get("water") or {}).get("shortname", "")
        if water not in DE_RIVERS or not s.get("latitude"):
            continue
        w_ts = [t for t in s.get("timeseries", []) if t.get("shortname") == "W"]
        if not w_ts:
            continue
        by_river.setdefault(water, []).append(s)
    chosen: list[dict[str, Any]] = []
    for river in DE_RIVERS:
        group = sorted(by_river.get(river, []), key=lambda s: s.get("km") or 0)
        # Prefer ordinary 15-minute river gauges over 1-minute tidal ones.
        regular = [g for g in group
                   if any(t.get("shortname") == "W" and t.get("equidistance") == 15
                          for t in g.get("timeseries", []))]
        group = regular or group
        if group:
            chosen.append(group[len(group) // 2])
        if len(chosen) >= limit:
            break
    return chosen[:limit]


def fetch_de(since: dt.datetime, limit: int) -> SourceResult:
    res = SourceResult("de", "Germany", "Europe")
    payload = _cached_metadata(
        "de-stations",
        lambda: fetch_json(
            "https://www.pegelonline.wsv.de/webservices/rest-api/v2/stations.json",
            params={"includeTimeseries": "true",
                    "includeCurrentMeasurement": "true",
                    "includeCharacteristicValues": "true"},
            timeout=12, retries=2))
    chosen = parse_pegel_stations(payload, limit)
    start = since.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def one(s):
        items = []
        raw = None
        try:
            meas = fetch_json(
                "https://www.pegelonline.wsv.de/webservices/rest-api/v2/"
                f"stations/{s['uuid']}/W/measurements.json",
                params={"start": start}, timeout=8, retries=2)
            raw = (f"measurements_{s.get('number')}", meas, len(meas))
            items = [{"dateTime": m.get("timestamp"),
                      "value": (_num(m.get("value")) / 100.0
                                if _num(m.get("value")) is not None else None),
                      "flow_cms": None} for m in meas]
        except FetchError as exc:
            log.warning("Pegelonline measurements failed for %s: %s",
                        s.get("shortname"), exc)
        if not items:
            # The catalogue already carries each gauge's current
            # measurement; use it rather than showing an empty gauge
            # when the measurements endpoint is slow.
            for ts in s.get("timeseries", []):
                if ts.get("shortname") != "W":
                    continue
                cur = ts.get("currentMeasurement") or {}
                v = _num(cur.get("value"))
                if cur.get("timestamp") and v is not None:
                    items = [{"dateTime": cur["timestamp"], "value": v / 100.0,
                              "flow_cms": None}]
        return s, items, raw

    for s, items, raw in _parallel(chosen, one, max_workers=4):
        sid = f"de:{s['uuid']}"
        river = clean_text((s.get("water") or {}).get("longname") or
                           (s.get("water") or {}).get("shortname"))
        # Characteristic values (e.g. MHW = mean high water) only when published.
        ref_high = None
        for ts in s.get("timeseries", []):
            for cv in ts.get("characteristicValues") or []:
                if str(cv.get("shortname", "")).upper() in ("MHW", "HHW"):
                    v = _num(cv.get("value"))
                    if v is not None:
                        ref_high = v / 100.0  # cm -> m
        if raw:
            res.raw.append(raw)
        res.stations.append(_station(
            station_id=sid, name=clean_text(s.get("longname") or s.get("shortname")).title(),
            river=river.title(), catchment=river.title(),
            region=clean_text(s.get("agency")).title(),
            lat=_num(s.get("latitude")), lon=_num(s.get("longitude")),
            typical_high_m=ref_high, source="de", country="Germany",
            continent="Europe", timezone="Europe/Berlin",
            reference_label=("Mean high water, MHW (Pegelonline/WSV)"
                             if ref_high is not None else ""),
            attribution="Pegelonline, WSV (Germany)"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
    empty = sum(1 for items in res.readings.values() if not items)
    if empty >= max(2, len(res.stations) // 4):
        res.warning = (f"{empty} German gauge(s) sent no new reading this "
                       "cycle; their last good data is kept.")
    if not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# ---------------------------------------------------------------------- USA
US_SITES = [
    "07010000",  # Mississippi at St. Louis
    "06934500",  # Missouri at Hermann
    "03294500",  # Ohio at Louisville
    "14105700",  # Columbia at The Dalles
    "09380000",  # Colorado at Lees Ferry
    "01646500",  # Potomac near Washington DC
    "11447650",  # Sacramento at Freeport
    "02198500",  # Savannah near Clyo
    "06893000",  # Missouri at Kansas City
    "12451000",  # Stehekin
    "08066500",  # Trinity at Dallas (verified at fetch; dropped if silent)
    "02236000",  # St. Johns at Jacksonville (verified at fetch)
]


def parse_usgs(payload: dict[str, Any]) -> tuple[list[dict], dict[str, list]]:
    stations: dict[str, dict[str, Any]] = {}
    readings: dict[str, list[dict[str, Any]]] = {}
    for ts in (payload.get("value") or {}).get("timeSeries", []):
        info = ts.get("sourceInfo") or {}
        code = str(((info.get("siteCode") or [{}])[0]).get("value", ""))
        if not code:
            continue
        sid = f"us:{code}"
        geo = (info.get("geoLocation") or {}).get("geogLocation") or {}
        name = clean_text(info.get("siteName")).title()
        river = name.split(" At ")[0].split(" Near ")[0]
        stations.setdefault(sid, _station(
            station_id=sid, name=name, river=river, catchment=river,
            lat=_num(geo.get("latitude")), lon=_num(geo.get("longitude")),
            source="us", country="United States", continent="North America",
            timezone="America/Chicago", attribution="USGS Water Services (USA)"))
        param = str(((ts.get("variable") or {}).get("variableCode") or [{}])[0].get("value", ""))
        unit = str(((ts.get("variable") or {}).get("unit") or {}).get("unitCode", ""))
        values = ((ts.get("values") or [{}])[0]).get("value") or []
        by_ts = {i["dateTime"]: i for i in readings.setdefault(sid, [])}
        for v in values:
            stamp = v.get("dateTime")
            raw = _num(v.get("value"))
            if stamp is None or raw is None or raw <= -999990:
                continue
            item = by_ts.setdefault(stamp, {"dateTime": stamp, "value": None,
                                            "flow_cms": None})
            if param == "00065":  # gage height, ft -> m
                item["value"] = raw * FT_TO_M if unit == "ft" else raw
            elif param == "00060":  # discharge, ft3/s -> m3/s
                item["flow_cms"] = raw * CFS_TO_CMS if "ft" in unit else raw
        readings[sid] = sorted(by_ts.values(), key=lambda i: i["dateTime"])
    # Keep curated stations even when an exact incremental window has
    # no new level for one of them; stored last-good data remains and
    # the station is not silently dropped from the source result.
    readings = {k: [i for i in v if i["value"] is not None]
                for k, v in readings.items()}
    for sid in stations:
        readings.setdefault(sid, [])
    return list(stations.values()), readings


def fetch_us(since: dt.datetime, limit: int) -> SourceResult:
    """USGS instantaneous values, chunked and incremental.

    The old single request asked for whole days for every site and
    could time out as one all-or-nothing call. Now sites are fetched
    in small parallel chunks over the exact watermark window; one
    chunk timing out degrades the source honestly while the other
    US gauges still land.
    """
    res = SourceResult("us", "United States", "North America")
    sites = US_SITES[:max(limit, 10)]
    # 12-hour minimum overlap: several USGS gauges publish with a few
    # hours' lag and a narrow exact window omits them entirely.
    # Unchanged overlap rows are not rewritten.
    start_dt = min(since, dt.datetime.now(dt.timezone.utc)
                   - dt.timedelta(hours=12))
    start = start_dt.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    end = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    chunks = [sites[i:i + 2] for i in range(0, len(sites), 2)]

    def one(chunk: list[str]):
        # USGS serves the same instantaneous-values API from two
        # genuine public hosts; measured live, either can stall while
        # the other answers in ~1s, so a failed chunk retries once
        # against the alternate host instead of the same slow path.
        last_error = ""
        for host in ("waterservices.usgs.gov", "nwis.waterservices.usgs.gov"):
            try:
                payload = fetch_json(
                    f"https://{host}/nwis/iv/",
                    params={"format": "json", "sites": ",".join(chunk),
                            "parameterCd": "00065,00060",
                            "startDT": start, "endDT": end,
                            "siteStatus": "all"},
                    timeout=8, retries=1)
                return chunk, payload, ""
            except FetchError as exc:
                last_error = str(exc)
                log.warning("USGS chunk %s via %s failed: %s",
                            ",".join(chunk), host, exc)
        return chunk, None, last_error

    stations_by_id: dict[str, dict[str, Any]] = {}
    readings: dict[str, list[dict[str, Any]]] = {}
    failed_chunks = 0
    last_error = ""
    for chunk, payload, error in _parallel(chunks, one, max_workers=6):
        if payload is None:
            failed_chunks += 1
            last_error = error
            continue
        chunk_stations, chunk_readings = parse_usgs(payload)
        for station in chunk_stations:
            stations_by_id[station["station_id"]] = station
        readings.update(chunk_readings)
        n = sum(len(v) for v in chunk_readings.values())
        res.raw.append((f"usgs_iv_{chunk[0]}", payload, n))
    if not stations_by_id:
        raise FetchError(last_error or "the source took too long to answer (timeout)")
    res.stations = list(stations_by_id.values())[:limit] if limit else \
        list(stations_by_id.values())
    keep = {s["station_id"] for s in res.stations}
    res.readings = {k: v for k, v in readings.items() if k in keep}
    res.bronze_rows = sum(len(v) for v in res.readings.values())
    if failed_chunks:
        res.warning = (f"{failed_chunks} USGS request group(s) did not answer "
                       "this cycle; the other US gauges updated and last "
                       "good data is kept for the rest.")
    return res


# ------------------------------------------------------------------- Canada
CA_SITES = ["08MF005", "05BH004", "02KF005", "05BL024", "08NL007",
            "02OJ016", "09EA004", "10NB001", "05BB001", "02HA003"]


def parse_canada(features: list[dict[str, Any]]) -> tuple[list[dict], dict[str, list]]:
    stations: dict[str, dict[str, Any]] = {}
    readings: dict[str, list[dict[str, Any]]] = {}
    for feat in features:
        props = feat.get("properties") or {}
        number = str(props.get("STATION_NUMBER", ""))
        if not number:
            continue
        sid = f"ca:{number}"
        coords = (feat.get("geometry") or {}).get("coordinates") or [None, None]
        name = clean_text(props.get("STATION_NAME")).title()
        river = re.split(r"\s+(?:At|Near|Above|Below)\s+", name)[0]
        stations.setdefault(sid, _station(
            station_id=sid, name=name, river=river, catchment=river,
            region=clean_text(props.get("PROV_TERR_STATE_LOC")),
            lat=_num(coords[1]), lon=_num(coords[0]),
            source="ca", country="Canada", continent="North America",
            timezone="America/Toronto",
            attribution="Environment and Climate Change Canada (GeoMet)"))
        level = _num(props.get("LEVEL"))
        if props.get("DATETIME") and level is not None:
            readings.setdefault(sid, []).append({
                "dateTime": props["DATETIME"], "value": level,
                "flow_cms": _num(props.get("DISCHARGE"))})
    stations = {k: v for k, v in stations.items() if readings.get(k)}
    readings = {k: sorted(v, key=lambda i: i["dateTime"])
                for k, v in readings.items() if k in stations}
    return list(stations.values()), readings


def fetch_ca(since: dt.datetime, limit: int) -> SourceResult:
    res = SourceResult("ca", "Canada", "North America")
    end = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)
    rng = (f"{since.strftime('%Y-%m-%dT%H:%M:%SZ')}/"
           f"{end.strftime('%Y-%m-%dT%H:%M:%SZ')}")

    def one(number: str):
        try:
            payload = fetch_json(
                "https://api.weather.gc.ca/collections/hydrometric-realtime/items",
                params={"f": "json", "limit": "5000", "STATION_NUMBER": number,
                        "datetime": rng, "sortby": "DATETIME"}, timeout=12, retries=2)
            return number, payload, ""
        except FetchError as exc:
            log.warning("Canada station %s failed: %s", number, exc)
            return number, None, str(exc)

    all_features: list[dict[str, Any]] = []
    failures = 0
    for number, payload, _error in _parallel(
            CA_SITES[:max(limit, 8)], one, max_workers=5):
        if payload is None:
            failures += 1
            continue
        feats = payload.get("features", [])
        all_features.extend(feats)
        res.raw.append((f"station_{number}", payload, len(feats)))
    stations, readings = parse_canada(all_features)
    if not stations and failures:
        raise FetchError("the source took too long to answer (timeout)")
    res.stations = stations[:limit] if limit else stations
    keep = {s["station_id"] for s in res.stations}
    res.readings = {k: v for k, v in readings.items() if k in keep}
    res.bronze_rows = sum(len(v) for v in res.readings.values())
    if failures:
        res.warning = (f"{failures} Canadian gauge(s) did not answer this "
                       "cycle; their last good data is kept.")
    return res


# ---------------------------------------------------------------- Australia
AU_SITES = [
    # station_no, name, river, lat, lon (Bureau of Meteorology registry)
    ("409001", "Murray River at Albury", "Murray River", -36.09163611, 146.90711667),
    # Verified live 2026-12-27 (earlier Ashvale/Hay picks returned no
    # series at all and were replaced, not silently dropped).
    ("42500201", "Darling River at Karoola", "Darling River", -32.908468, 142.377036),
    ("409215", "Murray River at Barmah", "Murray River", -36.01760591, 144.9610344),
    ("143856A", "Brisbane River at Burtons Bridge", "Brisbane River", -27.5, 152.69),
    ("210056", "Hunter River at Aberdeen", "Hunter River", -32.1588, 150.8811),
    ("412194", "Lachlan River at 4 Mile", "Lachlan River", -34.248, 144.1987),
    ("405276", "Goulburn River at Garry", "Goulburn River", -36.24143297, 145.2869464),
    ("222219", "Snowy River at Basin Creek", "Snowy River", -37.49908473, 148.2736248),
    ("G8140040", "Daly River at Mt Nancar", "Daly River", -13.829727613, 130.735231143),
    ("410730", "Cotter River at Gingera", "Cotter River", -35.58805556, 148.8219167),
]
BOM_URL = "https://www.bom.gov.au/waterdata/services"


def parse_bom_values(payload: list[dict[str, Any]]) -> list[dict[str, Any]]:
    items = []
    for block in payload or []:
        for stamp, value in block.get("data") or []:
            items.append({"dateTime": stamp, "value": _num(value),
                          "flow_cms": None})
    return items


def fetch_au(since: dt.datetime, limit: int) -> SourceResult:
    """BOM KiWIS in parallel, with series-id metadata cached.

    The old serial loop could spend half a minute discovering series
    ids station by station. Discovery is cached for hours; values are
    fetched for all stations at once with bounded waits.
    """
    res = SourceResult("au", "Australia", "Oceania")
    end = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)

    def candidates_for(number: str) -> list[dict[str, Any]]:
        def load():
            ts_list = fetch_json(BOM_URL, timeout=12, retries=2, params={
                "service": "kisters", "type": "queryServices",
                "request": "getTimeseriesList", "datasource": "0",
                "format": "objson", "station_no": number,
                "parametertype_name": "Water Course Level",
                "returnfields": "ts_id,ts_name,ts_unitsymbol"})
            found = []
            for pref in ("DMQaQc.Merged.HourlyMean", "Received.ProvisionalFlood",
                         "Harmonised.Validated", "Received.Validated",
                         "Received.Provisional", "Harmonised.Provisional",
                         "Received.Combined"):
                cand = next((t for t in ts_list
                             if pref in str(t.get("ts_name", ""))), None)
                if cand and cand not in found:
                    found.append(cand)
            return found
        return _cached_metadata(f"au-series:{number}", load)

    def one(site):
        number, name, river, lat, lon = site
        sid = f"au:{number}"
        raw = []
        try:
            candidates = candidates_for(number)
            if not candidates:
                return site, [], raw, "no level series"
            items = []
            for pick in candidates:  # some series exist but hold no recent data
                payload = fetch_json(BOM_URL, timeout=12, retries=2, params={
                    "service": "kisters", "type": "queryServices",
                    "request": "getTimeseriesValues", "datasource": "0",
                    "format": "dajson", "ts_id": pick["ts_id"],
                    "from": since.strftime("%Y-%m-%d"),
                    "to": end.strftime("%Y-%m-%d"),
                    "returnfields": "Timestamp,Value"})
                items = parse_bom_values(payload)
                raw.append((f"values_{number}", payload, len(items)))
                if items:
                    break
            return site, items, raw, ""
        except FetchError as exc:
            log.warning("BOM station %s failed: %s", number, exc)
            return site, [], raw, str(exc)

    failures = 0
    for site, items, raw, error in _parallel(
            AU_SITES[:max(limit, 8)], one, max_workers=6):
        number, name, river, lat, lon = site
        if error:
            failures += 1
        sid = f"au:{number}"
        res.raw.extend(raw)
        res.stations.append(_station(
            station_id=sid, name=name, river=river, catchment=river,
            lat=lat, lon=lon, source="au", country="Australia",
            continent="Oceania", timezone="Australia/Sydney",
            attribution="Bureau of Meteorology water data (Australia)"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
    if not res.stations and failures:
        raise FetchError("the source took too long to answer (timeout)")
    res.stations = res.stations[:limit] if limit else res.stations
    keep = {s["station_id"] for s in res.stations}
    res.readings = {k: v for k, v in res.readings.items() if k in keep}
    res.bronze_rows = sum(len(v) for v in res.readings.values())
    empty = sum(1 for items in res.readings.values() if not items)
    if failures or empty >= max(2, len(res.stations) // 4):
        res.warning = (f"{max(failures, empty)} Australian gauge(s) sent no "
                       "new reading this cycle; their last good data is kept.")
    return res


# -------------------------------------------------------------------- Brazil
# Registry values from the ANA station inventory (verified at build).
BR_SITES = [
    # code, name, river, lat, lon, state (ANA inventory, verified 2026-12-27)
    ("14990000", "Rio Negro at Manaus", "Rio Negro", -3.1383, -60.0272, "Amazonas"),
    ("17050001", "Amazon River at Obidos", "Amazon River", -1.9192, -55.5131, "Para"),
    ("15400000", "Madeira River at Porto Velho", "Madeira River", -8.7483, -63.9169, "Rondonia"),
    ("46998000", "Sao Francisco River at Barra", "Sao Francisco River", -11.0928, -43.1403, "Bahia"),
    ("86895000", "Taquari River at Porto Mariante", "Taquari River", -29.6922, -51.97, "Rio Grande do Sul"),
    ("13600002", "Acre River at Rio Branco", "Acre River", -9.975, -67.8008, "Acre"),
    ("17093000", "Juruena River at Fontanilhas", "Juruena River", -11.3583, -58.3428, "Mato Grosso"),
]
ANA_URL = "https://telemetriaws1.ana.gov.br/ServiceANA.asmx/DadosHidrometeorologicos"


def parse_ana_xml(text: str) -> list[dict[str, Any]]:
    """ANA DadosHidrometeorologicos XML. Nivel is in centimetres,
    Vazao in m3/s, DataHora local (America/Sao_Paulo, UTC-3)."""
    items = []
    for block in re.findall(r"<DadosHidrometereologicos[^>]*>(.*?)"
                            r"</DadosHidrometereologicos>", text, re.S):
        def tag(name: str) -> str | None:
            m = re.search(rf"<{name}>(.*?)</{name}>", block, re.S)
            return m.group(1).strip() if m else None
        stamp_raw = tag("DataHora")
        nivel = _num(tag("Nivel"))
        if not stamp_raw or nivel is None:
            continue
        try:
            local = dt.datetime.strptime(stamp_raw.strip(), "%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
        utc = (local + dt.timedelta(hours=3)).replace(tzinfo=dt.timezone.utc)
        items.append({"dateTime": utc.isoformat().replace("+00:00", "Z"),
                      "value": nivel / 100.0, "flow_cms": _num(tag("Vazao"))})
    items.sort(key=lambda i: i["dateTime"])
    return items


def fetch_br(since: dt.datetime, limit: int) -> SourceResult:
    res = SourceResult("br", "Brazil", "South America")
    end = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)

    def one(site):
        number = site[0]
        try:
            text = fetch_text(ANA_URL, params={
                "codEstacao": number,
                "dataInicio": since.strftime("%d/%m/%Y"),
                "dataFim": end.strftime("%d/%m/%Y")}, timeout=12, retries=2)
            return site, parse_ana_xml(text), text, ""
        except FetchError as exc:
            log.warning("ANA station %s failed: %s", number, exc)
            return site, [], "", str(exc)

    failures = 0
    for site, items, text, error in _parallel(
            BR_SITES[:max(limit, 5)], one, max_workers=4):
        number, name, river, lat, lon, region = site
        if error:
            failures += 1
        sid = f"br:{number}"
        res.raw.append((f"station_{number}", text, len(items)))
        res.stations.append(_station(
            station_id=sid, name=name, river=river, catchment=river,
            region=region, lat=lat, lon=lon, source="br", country="Brazil",
            continent="South America", timezone="America/Sao_Paulo",
            attribution="ANA telemetria (Brazil)"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
    if not res.stations and failures:
        raise FetchError("the source took too long to answer (timeout)")
    res.stations = res.stations[:limit] if limit else res.stations
    keep = {s["station_id"] for s in res.stations}
    res.readings = {k: v for k, v in res.readings.items() if k in keep}
    res.bronze_rows = sum(len(v) for v in res.readings.values())
    empty = sum(1 for items in res.readings.values() if not items)
    if failures or empty >= max(2, len(res.stations) // 4):
        res.warning = (f"{max(failures, empty)} Brazilian gauge(s) sent no "
                       "new reading this cycle; their last good data is kept.")
    return res


# ----------------------------------------------------------------- Thailand
def parse_thaiwater_load(payload: dict[str, Any], limit: int) -> list[dict[str, Any]]:
    """Pick key telemetry stations spread across basins (real gauges,
    water level in m above sea level, published bank/critical levels)."""
    data = (payload.get("waterlevel_data") or {}).get("data") or []
    cands = []
    for s in data:
        st = s.get("station") or {}
        if s.get("station_type") != "tele_waterlevel":
            continue
        if _num(s.get("waterlevel_msl")) is None:
            continue
        if not st.get("tele_station_lat") or not st.get("id"):
            continue
        basin = ((s.get("basin") or {}).get("basin_name") or {}).get("en", "")
        cands.append((basin, s))
    # Round-robin across basins, discharge-reporting stations first.
    by_basin: dict[str, list] = {}
    for basin, s in cands:
        by_basin.setdefault(basin or "Thailand", []).append(s)
    for group in by_basin.values():
        group.sort(key=lambda s: (0 if _num(s.get("discharge")) is not None else 1,
                                  str((s.get("station") or {}).get("tele_station_oldcode") or "")))
    chosen: list[dict[str, Any]] = []
    basins = sorted(by_basin)
    while len(chosen) < limit and basins:
        progressed = False
        for basin in list(basins):
            if by_basin[basin]:
                chosen.append(by_basin[basin].pop(0))
                progressed = True
                if len(chosen) >= limit:
                    break
            else:
                basins.remove(basin)
        if not progressed:
            break
    return chosen


def parse_thaiwater_graph(payload: dict[str, Any]) -> list[dict[str, Any]]:
    items = []
    for pt in ((payload.get("data") or {}).get("graph_data") or []):
        stamp = pt.get("datetime")
        if not stamp:
            continue
        # ThaiWater timestamps are Asia/Bangkok local (UTC+7, no DST).
        try:
            local = dt.datetime.strptime(str(stamp), "%Y-%m-%d %H:%M")
        except ValueError:
            continue
        if _num(pt.get("value")) is None:
            continue  # hourly grid padding / future slots, not readings
        utc = (local - dt.timedelta(hours=7)).replace(tzinfo=dt.timezone.utc)
        items.append({"dateTime": utc.isoformat().replace("+00:00", "Z"),
                      "value": _num(pt.get("value")),
                      "flow_cms": _num(pt.get("discharge"))})
    return items


def fetch_th(since: dt.datetime, limit: int) -> SourceResult:
    res = SourceResult("th", "Thailand", "Asia")
    payload = _cached_metadata(
        "th-waterlevel-load",
        lambda: fetch_json(
            "https://api-v3.thaiwater.net/api/v1/thaiwater30/public/waterlevel_load",
            timeout=12, retries=2),
        ttl=900)
    end = dt.datetime.now(dt.timezone.utc) + dt.timedelta(days=1)
    chosen = parse_thaiwater_load(payload, limit)

    def one(s):
        st = s.get("station") or {}
        items: list[dict[str, Any]] = []
        raw = None
        try:
            graph = fetch_json(
                "https://api-v3.thaiwater.net/api/v1/thaiwater30/public/waterlevel_graph",
                params={"station_type": "tele_waterlevel", "station_id": st["id"],
                        "start_date": since.strftime("%Y-%m-%d"),
                        "end_date": end.strftime("%Y-%m-%d")}, timeout=12, retries=2)
            items = parse_thaiwater_graph(graph)
            raw = (f"graph_{st['id']}", graph, len(items))
        except FetchError as exc:
            log.warning("ThaiWater graph failed for %s: %s", st["id"], exc)
        if not items:  # fall back to the snapshot reading itself
            stamp = s.get("waterlevel_datetime")
            if stamp:
                items = parse_thaiwater_graph({"data": {"graph_data": [{
                    "datetime": stamp, "value": _num(s.get("waterlevel_msl")),
                    "discharge": _num(s.get("discharge"))}]}})
        return s, items, raw

    for s, items, raw in _parallel(chosen, one, max_workers=6):
        st = s.get("station") or {}
        sid = f"th:{st['id']}"
        basin = ((s.get("basin") or {}).get("basin_name") or {}).get("en", "")
        code = clean_text(st.get("tele_station_oldcode"))
        name_th = clean_text((st.get("tele_station_name") or {}).get("th"))
        # English primary name from ThaiWater's own English geocode
        # fields; Thai script kept only as a secondary original label.
        name, river, town, province = names_mod.thai_station_english(
            st, s.get("geocode") or {}, basin,
            clean_text(s.get("river_name")))
        name_original = " ".join(x for x in (code, name_th) if x)
        bank = _num(st.get("min_bank"))
        critical = _num(st.get("critical_level_msl"))
        # ThaiWater bank/critical fields are not on a consistent datum
        # at every agency station; only keep them when they sit in a
        # plausible band above the current level (never invent, and
        # never show a bank level 30 m below the water).
        level_now = _num(s.get("waterlevel_msl"))
        if bank is not None and level_now is not None and not (0 <= bank - level_now <= 20):
            bank = None
        if critical is not None and level_now is not None and not (0 <= critical - level_now <= 25):
            critical = None
        if raw:
            res.raw.append(raw)
        res.stations.append(_station(
            station_id=sid, name=name, name_original=name_original,
            river=river, catchment=basin, town=town, region=province,
            lat=_num(st.get("tele_station_lat")), lon=_num(st.get("tele_station_long")),
            typical_high_m=bank,
            danger_m=critical if (critical and bank and critical > bank) else None,
            source="th", country="Thailand", continent="Asia",
            timezone="Asia/Bangkok",
            reference_label=("Bank level / critical level, m MSL (ThaiWater/HII)"
                             if bank else ""),
            attribution="ThaiWater / Hydro-Informatics Institute (Thailand)"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
    empty = sum(1 for items in res.readings.values() if not items)
    if empty >= max(2, len(res.stations) // 4):
        res.warning = (f"{empty} Thai gauge(s) sent no new reading this "
                       "cycle; their last good data is kept.")
    if not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# ------------------------------------------------------------------- Poland
PL_RIVERS = ["Wisła", "Odra", "Warta", "Bug", "Narew", "San", "Noteć",
             "Biebrza", "Wieprz", "Dunajec", "Pilica", "Bóbr"]


def parse_imgw(payload: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    by_river: dict[str, list] = {}
    for s in payload:
        if _num(s.get("stan_wody")) is None or not s.get("lat"):
            continue
        by_river.setdefault(clean_text(s.get("rzeka")), []).append(s)
    chosen: list[dict[str, Any]] = []
    for river in PL_RIVERS:
        group = sorted(by_river.get(river, []),
                       key=lambda s: (0 if _num(s.get("przeplyw")) is not None else 1,
                                      float(s.get("kilometr_biegu_rzeki") or 0)))
        # spread along the river: take a mid-course gauge
        if group:
            chosen.append(group[len(group) // 2])
        if len(chosen) >= limit:
            break
    if len(chosen) < limit:  # fill from any other reporting river
        rest = [s for r, g in sorted(by_river.items()) if r not in PL_RIVERS
                for s in g[:1]]
        chosen.extend(rest[:limit - len(chosen)])
    return chosen[:limit]


def fetch_pl(since: dt.datetime, limit: int) -> SourceResult:
    """IMGW-PIB current snapshot: level cm, flow m3/s, published
    warning (stan ostrzegawczy) and alarm (stan alarmowy) levels.
    History accumulates run by run."""
    from zoneinfo import ZoneInfo

    res = SourceResult("pl", "Poland", "Europe")
    payload = fetch_json("https://danepubliczne.imgw.pl/api/data/hydro",
                         timeout=12, retries=2)
    res.raw.append(("hydro_snapshot", payload, len(payload)))
    warsaw = ZoneInfo("Europe/Warsaw")
    for s in parse_imgw(payload, limit):
        sid = f"pl:{s['id_stacji']}"
        stamp = s.get("stan_wody_data_pomiaru")
        items = []
        if stamp:
            try:
                local = dt.datetime.strptime(str(stamp), "%Y-%m-%d %H:%M:%S")
                utc = local.replace(tzinfo=warsaw).astimezone(dt.timezone.utc)
                level_cm = _num(s.get("stan_wody"))
                items = [{"dateTime": utc.isoformat().replace("+00:00", "Z"),
                          "value": level_cm / 100.0 if level_cm is not None else None,
                          "flow_cms": _num(s.get("przeplyw"))}]
            except ValueError:
                items = []
        warn_cm, alarm_cm = _num(s.get("stan_ostrzegawczy")), _num(s.get("stan_alarmowy"))
        res.stations.append(_station(
            station_id=sid, name=clean_text(s.get("stacja")),
            river=clean_text(s.get("rzeka")), catchment=clean_text(s.get("rzeka")),
            region=clean_text(s.get("wojewodztwo")),
            lat=_num(s.get("lat")), lon=_num(s.get("lon")),
            warning_m=warn_cm / 100.0 if warn_cm else None,
            danger_m=alarm_cm / 100.0 if alarm_cm else None,
            source="pl", country="Poland", continent="Europe",
            timezone="Europe/Warsaw",
            reference_label="Warning / alarm level (IMGW-PIB)",
            attribution="IMGW-PIB public data (Poland)"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
    return res


# ------------------------------------------------------------------ Czechia
CZ_STREAMS = ["Labe", "Vltava", "Morava", "Odra", "Ohře", "Berounka",
              "Sázava", "Dyje", "Lužnice", "Úpa", "Orlice", "Bečva"]


def parse_chmi_meta(payload: dict[str, Any], limit: int) -> list[dict[str, Any]]:
    data = ((payload.get("data") or {}).get("data") or {})
    header = str(data.get("header", "")).split(",")
    rows = [dict(zip(header, vals)) for vals in data.get("values", [])]
    by_stream: dict[str, list] = {}
    for r in rows:
        if r.get("GEOGR1") is None or r.get("SPA1H") is None:
            continue
        by_stream.setdefault(clean_text(r.get("STREAM_NAME")), []).append(r)
    chosen: list[dict[str, Any]] = []
    for stream in CZ_STREAMS:
        group = by_stream.get(stream, [])
        if group:
            chosen.append(group[len(group) // 2])
        if len(chosen) >= limit:
            break
    return chosen[:limit]


def parse_chmi_data(payload: dict[str, Any]) -> list[dict[str, Any]]:
    by_ts: dict[str, dict[str, Any]] = {}
    for obj in payload.get("objList", []):
        for ts in obj.get("tsList", []):
            for pt in ts.get("tsData", []):
                stamp = pt.get("dt")
                if not stamp:
                    continue
                item = by_ts.setdefault(stamp, {"dateTime": stamp, "value": None,
                                                "flow_cms": None})
                if ts.get("tsConID") == "H":
                    v = _num(pt.get("value"))
                    item["value"] = v / 100.0 if v is not None else None
                elif ts.get("tsConID") == "Q":
                    item["flow_cms"] = _num(pt.get("value"))
    return [by_ts[k] for k in sorted(by_ts) if by_ts[k]["value"] is not None]


def fetch_cz(since: dt.datetime, limit: int) -> SourceResult:
    res = SourceResult("cz", "Czechia", "Europe")
    meta = _cached_metadata(
        "cz-meta",
        lambda: fetch_json(
            "https://opendata.chmi.cz/hydrology/now/metadata/meta1.json",
            timeout=12, retries=2))
    chosen = parse_chmi_meta(meta, limit)

    def one(r):
        items: list[dict[str, Any]] = []
        raw = None
        try:
            payload = fetch_json(
                f"https://opendata.chmi.cz/hydrology/now/data/{r['objID']}.json",
                timeout=12, retries=2)
            items = parse_chmi_data(payload)
            raw = (f"data_{r['DBC']}", payload, len(items))
        except FetchError as exc:
            log.warning("CHMI data failed for %s: %s", r["objID"], exc)
        return r, items, raw

    for r, items, raw in _parallel(chosen, one, max_workers=6):
        sid = f"cz:{r['objID']}"
        spa1, spa3 = _num(r.get("SPA1H")), _num(r.get("SPA3H"))
        if raw:
            res.raw.append(raw)
        res.stations.append(_station(
            station_id=sid, name=clean_text(r.get("STATION_NAME")),
            river=clean_text(r.get("STREAM_NAME")),
            catchment=clean_text(r.get("STREAM_NAME")),
            lat=_num(r.get("GEOGR1")), lon=_num(r.get("GEOGR2")),
            warning_m=spa1 / 100.0 if spa1 else None,
            danger_m=spa3 / 100.0 if spa3 else None,
            source="cz", country="Czechia", continent="Europe",
            timezone="Europe/Prague",
            reference_label="Flood activity levels SPA1 / SPA3 (CHMI)",
            attribution="Czech Hydrometeorological Institute (CHMI) open data"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
    empty = sum(1 for items in res.readings.values() if not items)
    if empty >= max(2, len(res.stations) // 4):
        res.warning = (f"{empty} Czech gauge(s) sent no new reading this "
                       "cycle; their last good data is kept.")
    if not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# ------------------------------------------------------------------ Finland
FI_RIVERS = ["Kemijoki", "Tornionjoki", "Oulujoki", "Kokemäenjoki",
             "Kymijoki", "Vuoksi", "Iijoki", "Kitinen", "Simojoen",
             "Pielisjoki", "Kyrönjoki", "Lapuanjoki"]
SYKE = "https://rajapinnat.ymparisto.fi/api/Hydrologiarajapinta/1.2/odata"


def _ddmmss(value: Any) -> float | None:
    """SYKE KoordLat/KoordLong are DDMMSS strings, e.g. '622536'."""
    text = str(value or "").strip()
    if len(text) < 5 or not text.isdigit():
        return None
    deg = int(text[:-4]); minutes = int(text[-4:-2]); sec = int(text[-2:])
    return deg + minutes / 60.0 + sec / 3600.0


def parse_syke_places(payload: dict[str, Any], limit: int) -> list[dict[str, Any]]:
    rows = payload.get("value", [])
    chosen: list[dict[str, Any]] = []
    used: set[int] = set()
    for river in FI_RIVERS:
        hits = [r for r in rows if r.get("Paikka_Id") not in used and (
            river.lower() in str(r.get("PaaVesalNimi") or "").lower()
            or river.lower() in str(r.get("Nimi") or "").lower())]
        for r in hits[:3]:
            chosen.append(r); used.add(r["Paikka_Id"])
        if len(chosen) >= limit:
            break
    if len(chosen) < limit:
        for r in rows:
            if r.get("Paikka_Id") not in used and "joki" in str(r.get("Nimi") or "").lower():
                chosen.append(r); used.add(r["Paikka_Id"])
            if len(chosen) >= limit:
                break
    return chosen[:limit]


def fetch_fi(since: dt.datetime, limit: int) -> SourceResult:
    """SYKE hydrology OData: daily water level (cm above sea level).

    Place catalogue is metadata-cached and level queries run in
    parallel. Checked every cycle by default (SMART_CADENCE=true can
    slow daily sources down); SYKE itself publishes daily levels.
    """
    res = SourceResult("fi", "Finland", "Europe")

    def load_places():
        def one_river(river):
            try:
                payload = fetch_json(
                    f"{SYKE}/Paikka",
                    params={"$filter": f"Suure_Id eq 1 and PaaVesalNimi eq '{river}'",
                            "$top": 50}, timeout=12, retries=2)
                return payload.get("value", [])
            except FetchError as exc:
                log.warning("SYKE places failed for %s: %s", river, exc)
                return []
        places: list[dict[str, Any]] = []
        for rows in _parallel(FI_RIVERS, one_river, max_workers=6):
            places.extend(rows)
        return places

    places = _cached_metadata("fi-places", load_places)
    candidates = parse_syke_places({"value": places}, limit * 3)

    def one(r):
        pid = r["Paikka_Id"]
        items: list[dict[str, Any]] = []
        raw = None
        try:
            data = fetch_json(
                f"{SYKE}/Vedenkorkeus",
                params={"$filter": (f"Paikka_Id eq {pid} and Aika ge "
                                    f"datetime'{since.strftime('%Y-%m-%d')}T00:00:00'"),
                        "$orderby": "Aika"}, timeout=12, retries=2)
            for row in data.get("value", []):
                v = _num(row.get("Arvo"))
                items.append({"dateTime": str(row.get("Aika")) + "Z",
                              "value": v / 100.0 if v is not None else None,
                              "flow_cms": None})
            raw = (f"level_{pid}", data, len(items))
        except FetchError as exc:
            log.warning("SYKE level failed for %s: %s", pid, exc)
        return r, items, raw

    for r, items, raw in _parallel(candidates, one, max_workers=6):
        if not items:
            continue
        pid = r["Paikka_Id"]
        sid = f"fi:{pid}"
        if raw:
            res.raw.append(raw)
        res.stations.append(_station(
            station_id=sid, name=clean_text(r.get("Nimi")),
            river=clean_text(r.get("PaaVesalNimi") or r.get("VesalNimi")),
            catchment=clean_text(r.get("PaaVesalNimi")),
            region=clean_text(r.get("KuntaNimi")),
            lat=_ddmmss(r.get("KoordLat")), lon=_ddmmss(r.get("KoordLong")),
            source="fi", country="Finland", continent="Europe",
            timezone="Europe/Helsinki",
            attribution="Finnish Environment Institute (SYKE) hydrology API"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
        if len(res.stations) >= limit:
            break
    if not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# ------------------------------------------------------------------- Sweden
SE_CATCHMENTS = ["Torneälven", "Luleälven", "Ångermanälven", "Indalsälven",
                 "Dalälven", "Klarälven", "Umeälven", "Skellefteälven",
                 "Ljungan", "Ljusnan", "Göta älv", "Motala ström"]
SMHI = "https://opendata-download-hydroobs.smhi.se/api/version/latest/parameter/2"


def parse_smhi_stations(payload: dict[str, Any], limit: int) -> list[dict[str, Any]]:
    rows = [s for s in payload.get("station", []) if s.get("active")]
    chosen: list[dict[str, Any]] = []
    used: set[str] = set()
    for catchment in SE_CATCHMENTS:
        for s in rows:
            if str(s.get("key")) in used:
                continue
            if catchment.lower() in str(s.get("catchmentName") or "").lower():
                chosen.append(s); used.add(str(s.get("key"))); break
        if len(chosen) >= limit:
            break
    return chosen[:limit]


def parse_smhi_data(payload: dict[str, Any]) -> list[dict[str, Any]]:
    items = []
    for pt in payload.get("value", []):
        stamp_ms = pt.get("date")
        v = _num(pt.get("value"))
        if stamp_ms is None or v is None:
            continue
        utc = dt.datetime.fromtimestamp(int(stamp_ms) / 1000, tz=dt.timezone.utc)
        items.append({"dateTime": utc.isoformat().replace("+00:00", "Z"),
                      "value": v, "flow_cms": v})
    return items


def fetch_se(since: dt.datetime, limit: int) -> SourceResult:
    """SMHI hydro observations: measured discharge (m3/s, 15-minute).
    value_kind=discharge; this is measured, not modelled."""
    res = SourceResult("se", "Sweden", "Europe")
    payload = _cached_metadata(
        "se-stations", lambda: fetch_json(f"{SMHI}/station.json", timeout=12, retries=2))
    candidates = parse_smhi_stations(payload, limit * 2)
    age_hours = (dt.datetime.now(dt.timezone.utc) - since).total_seconds() / 3600
    period = "latest-hour" if age_hours <= 1.5 else "latest-day"

    def one(s):
        items: list[dict[str, Any]] = []
        raw = None
        try:
            try:
                data = fetch_json(
                    f"{SMHI}/station/{s['key']}/period/{period}/data.json",
                    timeout=12, retries=2)
            except FetchError as exc:
                if "404" not in str(exc):
                    raise  # a timeout retry via another period doubles the wait
                fallback = "latest-day" if period == "latest-hour" else "latest-hour"
                data = fetch_json(
                    f"{SMHI}/station/{s['key']}/period/{fallback}/data.json",
                    timeout=12, retries=1)
            items = parse_smhi_data(data)
            raw = (f"data_{s['key']}", data, len(items))
        except FetchError as exc:
            log.warning("SMHI data failed for %s: %s", s["key"], exc)
        return s, items, raw

    for s, items, raw in _parallel(candidates, one, max_workers=6):
        if not items:
            continue
        sid = f"se:{s['key']}"
        if raw:
            res.raw.append(raw)
        res.stations.append(_station(
            station_id=sid, name=clean_text(s.get("name")).title(),
            river=clean_text(s.get("catchmentName")),
            catchment=clean_text(s.get("catchmentName")),
            region=clean_text(s.get("region")),
            lat=_num(s.get("latitude")), lon=_num(s.get("longitude")),
            source="se", country="Sweden", continent="Europe",
            timezone="Europe/Stockholm", value_kind="discharge",
            attribution="SMHI hydro observations (Sweden), measured discharge"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
        if len(res.stations) >= limit:
            break
    if not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# --------------------------------------------------------------- New Zealand
NZ_RIVERS = ["Hutt River", "Ruamahanga River", "Manawatu", "Whanganui",
             "Wairarapa", "Otaki River", "Waiohine River", "Tauherenikau",
             "Akatarawa River", "Wainuiomata River", "Mangaroa River",
             "Pahaoa River"]
HILLTOP = "https://hilltop.gw.govt.nz/data.hts"


def parse_hilltop_sites(xml_text: str, limit: int) -> list[dict[str, Any]]:
    sites = []
    for m in re.finditer(r'<Site Name="([^"]+)">\s*<Latitude>([\d.\-]+)</Latitude>'
                         r'\s*<Longitude>([\d.\-]+)</Longitude>', xml_text):
        sites.append({"name": m.group(1), "lat": _num(m.group(2)),
                      "lon": _num(m.group(3))})
    chosen: list[dict[str, Any]] = []
    used: set[str] = set()
    for river in NZ_RIVERS:
        for s in sites:
            if s["name"] in used:
                continue
            if river.lower() in s["name"].lower() and " at " in s["name"] \
                    and not s["name"].lower().startswith("lake"):
                chosen.append(s); used.add(s["name"]); break
        if len(chosen) >= limit:
            break
    if len(chosen) < limit:
        for s in sites:
            if s["name"] not in used and "River at" in s["name"] \
                    and not s["name"].lower().startswith("lake"):
                chosen.append(s); used.add(s["name"])
            if len(chosen) >= limit:
                break
    return chosen[:limit]


def parse_hilltop_data(xml_text: str) -> list[dict[str, Any]]:
    """Hilltop Stage series: mm, Pacific/Auckland local time."""
    from zoneinfo import ZoneInfo

    auckland = ZoneInfo("Pacific/Auckland")
    items = []
    for stamp, raw in re.findall(r"<E><T>([^<]+)</T><I1>([\d.\-]+)</I1></E>",
                                 xml_text):
        v = _num(raw)
        if v is None:
            continue
        try:
            local = dt.datetime.fromisoformat(stamp)
        except ValueError:
            continue
        utc = local.replace(tzinfo=auckland).astimezone(dt.timezone.utc)
        items.append({"dateTime": utc.isoformat().replace("+00:00", "Z"),
                      "value": v / 1000.0, "flow_cms": None})
    items.sort(key=lambda i: i["dateTime"])
    return items


def fetch_nz(since: dt.datetime, limit: int) -> SourceResult:
    """Greater Wellington Regional Council Hilltop server (public,
    no login): river stage in mm, 5-minute."""
    import urllib.parse

    res = SourceResult("nz", "New Zealand", "Oceania")
    sites_xml = _cached_metadata(
        "nz-sites",
        lambda: fetch_text(
            f"{HILLTOP}?Service=Hilltop&Request=SiteList&Measurement=Stage"
            "&Location=LatLong", timeout=12, retries=2))
    chosen = parse_hilltop_sites(sites_xml, limit * 2)
    # Hilltop accepts an ISO start/Now interval; this keeps a 3-minute
    # cycle from re-downloading whole days of 5-minute readings.
    start = since.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

    def one(s):
        sid = "nz:" + re.sub(r"[^A-Za-z0-9]+", "-", s["name"]).strip("-").lower()
        items: list[dict[str, Any]] = []
        raw = None
        try:
            xml_text = fetch_text(
                f"{HILLTOP}?Service=Hilltop&Request=GetData"
                f"&Site={urllib.parse.quote(s['name'])}"
                f"&Measurement=Stage&TimeInterval={start}/Now", timeout=12, retries=2)
            items = parse_hilltop_data(xml_text)
            raw = (f"stage_{sid[3:]}", xml_text, len(items))
        except FetchError as exc:
            log.warning("Hilltop data failed for %s: %s", s["name"], exc)
        return s, sid, items, raw

    fetched = _parallel(chosen, one, max_workers=6)
    # Prefer sites that actually sent stage data; empty candidates
    # only fill the list if not enough live sites answered.
    fetched.sort(key=lambda row: 0 if row[2] else 1)
    for s, sid, items, raw in fetched[:limit]:
        river = s["name"].split(" at ")[0]
        if raw:
            res.raw.append(raw)
        res.stations.append(_station(
            station_id=sid, name=s["name"], river=river, catchment=river,
            region="Greater Wellington", lat=s["lat"], lon=s["lon"],
            source="nz", country="New Zealand", continent="Oceania",
            timezone="Pacific/Auckland",
            attribution="Greater Wellington Regional Council Hilltop (NZ)"))
        res.readings[sid] = items
        res.bronze_rows += len(items)
    empty = sum(1 for items in res.readings.values() if not items)
    if empty >= max(2, len(res.stations) // 4):
        res.warning = (f"{empty} New Zealand gauge(s) sent no new reading "
                       "this cycle; their last good data is kept.")
    if not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# ------------------------------------------- modelled discharge (GloFAS)
# Major rivers in countries/continents with no verified open gauge feed
# (notably Africa, and Asia's great rivers). Values are MODELLED daily
# river discharge from GloFAS via the Open-Meteo Flood API — labelled
# as modelled everywhere, never presented as gauge readings.
MODELLED_RIVERS = [
    # name, river, country, continent, lat, lon, timezone
    ("Ganges at Varanasi", "Ganges", "India", "Asia", 25.32, 82.96, "Asia/Kolkata"),
    ("Ganges at Patna", "Ganges", "India", "Asia", 25.61, 85.14, "Asia/Kolkata"),
    ("Brahmaputra at Guwahati", "Brahmaputra", "India", "Asia", 26.24, 91.73, "Asia/Kolkata"),
    ("Godavari at Rajahmundry", "Godavari", "India", "Asia", 17.0, 81.73, "Asia/Kolkata"),
    ("Krishna at Vijayawada", "Krishna", "India", "Asia", 16.41, 80.65, "Asia/Kolkata"),
    ("Mahanadi at Cuttack", "Mahanadi", "India", "Asia", 20.46, 85.88, "Asia/Kolkata"),
    ("Indus at Sukkur", "Indus", "Pakistan", "Asia", 27.81, 68.86, "Asia/Karachi"),
    ("Mekong at Vientiane", "Mekong", "Laos", "Asia", 17.87, 102.5, "Asia/Vientiane"),
    ("Mekong at Phnom Penh", "Mekong", "Cambodia", "Asia", 11.51, 104.98, "Asia/Phnom_Penh"),
    ("Yangtze at Wuhan", "Yangtze", "China", "Asia", 30.68, 114.37, "Asia/Shanghai"),
    ("Yellow River at Zhengzhou", "Yellow River", "China", "Asia", 34.86, 113.75, "Asia/Shanghai"),
    ("Pearl River at Guangzhou", "Pearl River", "China", "Asia", 23.08, 113.26, "Asia/Shanghai"),
    ("Irrawaddy at Mandalay", "Irrawaddy", "Myanmar", "Asia", 22.08, 95.97, "Asia/Yangon"),
    ("Red River at Hanoi", "Red River", "Vietnam", "Asia", 21.03, 105.8, "Asia/Ho_Chi_Minh"),
    ("Amur at Khabarovsk", "Amur", "Russia", "Asia", 48.58, 134.97, "Asia/Vladivostok"),
    ("Tigris at Baghdad", "Tigris", "Iraq", "Asia", 33.41, 44.26, "Asia/Baghdad"),
    ("Euphrates at Nasiriyah", "Euphrates", "Iraq", "Asia", 31.1, 46.26, "Asia/Baghdad"),
    ("Nile at Cairo", "Nile", "Egypt", "Africa", 29.94, 31.24, "Africa/Cairo"),
    ("Nile at Khartoum", "Nile", "Sudan", "Africa", 15.49, 32.43, "Africa/Khartoum"),
    ("Blue Nile at Wad Madani", "Blue Nile", "Sudan", "Africa", 14.35, 33.51, "Africa/Khartoum"),
    ("White Nile at Juba", "White Nile", "South Sudan", "Africa", 4.76, 31.57, "Africa/Juba"),
    ("Congo at Kinshasa", "Congo", "DR Congo", "Africa", -4.32, 15.31, "Africa/Kinshasa"),
    ("Ubangi at Bangui", "Ubangi", "Central African Republic", "Africa", 4.39, 18.66, "Africa/Bangui"),
    ("Kasai at Ilebo", "Kasai", "DR Congo", "Africa", -4.42, 20.6, "Africa/Kinshasa"),
    ("Niger at Niamey", "Niger", "Niger", "Africa", 13.51, 2.02, "Africa/Niamey"),
    ("Niger at Onitsha", "Niger", "Nigeria", "Africa", 6.04, 6.69, "Africa/Lagos"),
    ("Benue at Makurdi", "Benue", "Nigeria", "Africa", 7.78, 8.49, "Africa/Lagos"),
    ("Zambezi at Victoria Falls", "Zambezi", "Zambia", "Africa", -17.92, 25.81, "Africa/Lusaka"),
    ("Zambezi at Tete", "Zambezi", "Mozambique", "Africa", -16.16, 33.59, "Africa/Maputo"),
    ("Orange at Upington", "Orange", "South Africa", "Africa", -28.45, 21.25, "Africa/Johannesburg"),
    ("Limpopo at Xai-Xai", "Limpopo", "Mozambique", "Africa", -25.05, 33.59, "Africa/Maputo"),
    ("Senegal at Podor", "Senegal", "Senegal", "Africa", 16.55, -14.86, "Africa/Dakar"),
    ("Volta at Akosombo", "Volta", "Ghana", "Africa", 6.25, 0.01, "Africa/Accra"),
    ("Okavango at Rundu", "Okavango", "Namibia", "Africa", -17.92, 19.72, "Africa/Windhoek"),
    ("Rufiji at Utete", "Rufiji", "Tanzania", "Africa", -7.99, 38.68, "Africa/Dar_es_Salaam"),
    ("Shire at Nsanje", "Shire", "Malawi", "Africa", -16.87, 35.27, "Africa/Blantyre"),
    ("Juba at Luuq", "Juba", "Somalia", "Africa", 3.8, 42.5, "Africa/Mogadishu"),
    ("Shebelle at Belet Weyne", "Shebelle", "Somalia", "Africa", 4.84, 45.1, "Africa/Mogadishu"),
    ("Omo at Omorate", "Omo", "Ethiopia", "Africa", 4.8, 35.98, "Africa/Addis_Ababa"),
    ("Chari at N'Djamena", "Chari", "Chad", "Africa", 12.11, 14.99, "Africa/Ndjamena"),
    ("Parana at Rosario", "Parana", "Argentina", "South America", -33.0, -60.64, "America/Argentina/Cordoba"),
    ("Paraguay at Asuncion", "Paraguay", "Paraguay", "South America", -25.28, -57.73, "America/Asuncion"),
    ("Orinoco at Ciudad Bolivar", "Orinoco", "Venezuela", "South America", 8.18, -63.55, "America/Caracas"),
    ("Magdalena at Barrancabermeja", "Magdalena", "Colombia", "South America", 7.07, -73.9, "America/Bogota"),
    ("Uruguay at Salto", "Uruguay", "Uruguay", "South America", -31.39, -58.02, "America/Montevideo"),
    ("Tocantins at Maraba", "Tocantins", "Brazil", "South America", -5.32, -49.12, "America/Belem"),
    ("Essequibo at Bartica", "Essequibo", "Guyana", "South America", 6.51, -58.62, "America/Guyana"),
    ("Mackenzie at Norman Wells", "Mackenzie", "Canada", "North America", 65.28, -126.83, "America/Yellowknife"),
    ("Yukon at Dawson City", "Yukon", "Canada", "North America", 64.06, -139.48, "America/Whitehorse"),
    ("Fraser at Hope", "Fraser", "Canada", "North America", 49.38, -121.54, "America/Vancouver"),
    ("Nelson at Gillam", "Nelson", "Canada", "North America", 56.35, -94.71, "America/Winnipeg"),
    ("Saskatchewan at Prince Albert", "Saskatchewan", "Canada", "North America", 53.2, -105.7, "America/Regina"),
    ("Rio Grande at El Paso", "Rio Grande", "United States", "North America", 31.78, -106.59, "America/Denver"),
    ("Colorado at Yuma", "Colorado", "United States", "North America", 32.72, -114.62, "America/Phoenix"),
    ("Danube at Vienna", "Danube", "Austria", "Europe", 48.31, 16.27, "Europe/Vienna"),
    ("Danube at Budapest", "Danube", "Hungary", "Europe", 47.5, 19.0, "Europe/Budapest"),
    ("Danube at Belgrade", "Danube", "Serbia", "Europe", 44.82, 20.56, "Europe/Belgrade"),
    ("Volga at Volgograd", "Volga", "Russia", "Europe", 48.76, 44.56, "Europe/Volgograd"),
    ("Dnieper at Kyiv", "Dnieper", "Ukraine", "Europe", 50.35, 30.52, "Europe/Kyiv"),
    ("Don at Rostov-on-Don", "Don", "Russia", "Europe", 47.23, 39.67, "Europe/Moscow"),
    ("Rhone at Lyon", "Rhone", "France", "Europe", 45.71, 4.78, "Europe/Paris"),
    ("Loire at Orleans", "Loire", "France", "Europe", 47.85, 1.96, "Europe/Paris"),
    ("Seine at Paris", "Seine", "France", "Europe", 48.85, 2.25, "Europe/Paris"),
    ("Po at Piacenza", "Po", "Italy", "Europe", 45.1, 9.75, "Europe/Rome"),
    ("Ebro at Zaragoza", "Ebro", "Spain", "Europe", 41.6, -0.83, "Europe/Madrid"),
    ("Guadalquivir at Seville", "Guadalquivir", "Spain", "Europe", 37.29, -6.09, "Europe/Madrid"),
    ("Tagus at Lisbon", "Tagus", "Portugal", "Europe", 38.77, -9.09, "Europe/Lisbon"),
    ("Douro at Porto", "Douro", "Portugal", "Europe", 41.1, -8.56, "Europe/Lisbon"),
    ("Fly at Kiunga", "Fly", "Papua New Guinea", "Oceania", -6.17, 141.24, "Pacific/Port_Moresby"),
    ("Sepik at Ambunti", "Sepik", "Papua New Guinea", "Oceania", -4.13, 142.93, "Pacific/Port_Moresby"),
    ("Waikato at Hamilton", "Waikato", "New Zealand", "Oceania", -37.79, 175.23, "Pacific/Auckland"),
    ("Clutha at Balclutha", "Clutha", "New Zealand", "Oceania", -46.28, 169.73, "Pacific/Auckland"),
    ("Fitzroy at Rockhampton", "Fitzroy", "Australia", "Oceania", -23.33, 150.46, "Australia/Brisbane"),
    ("Burdekin at Home Hill", "Burdekin", "Australia", "Oceania", -19.62, 147.37, "Australia/Brisbane"),
    ("Ord at Kununurra", "Ord", "Australia", "Oceania", -15.77, 128.64, "Australia/Perth"),
    ("Flinders at Normanton", "Flinders", "Australia", "Oceania", -17.67, 141.03, "Australia/Brisbane"),
]


def parse_openmeteo_flood(payload: Any, sites: list[tuple],
                          today: dt.date) -> tuple[list[dict], dict[str, list]]:
    """Open-Meteo Flood API (GloFAS modelled daily discharge, m3/s).
    Only days up to today are kept — forecast days are not readings."""
    blocks = payload if isinstance(payload, list) else [payload]
    stations: list[dict[str, Any]] = []
    readings: dict[str, list[dict[str, Any]]] = {}
    for site, block in zip(sites, blocks):
        name, river, country, continent, lat, lon, tz = site
        sid = "omf:" + re.sub(r"[^A-Za-z0-9]+", "-", name).strip("-").lower()
        daily = (block or {}).get("daily") or {}
        items = []
        for stamp, value in zip(daily.get("time") or [],
                                daily.get("river_discharge") or []):
            v = _num(value)
            if v is None:
                continue
            try:
                day = dt.date.fromisoformat(str(stamp))
            except ValueError:
                continue
            if day > today:
                continue
            items.append({"dateTime": f"{day.isoformat()}T12:00:00Z",
                          "value": v, "flow_cms": v})
        if not items or max(i["value"] for i in items) <= 0:
            continue  # coordinate snapped to a dry cell; skip honestly
        stations.append(_station(
            station_id=sid, name=name, river=river, catchment=river,
            lat=lat, lon=lon, source="omf", country=country,
            continent=continent, timezone=tz, value_kind="discharge",
            reference_label="Modelled discharge (GloFAS), not a gauge",
            attribution="GloFAS modelled discharge via Open-Meteo Flood API"))
        readings[sid] = items
    return stations, readings


def fetch_omf(since: dt.datetime, limit: int) -> SourceResult:
    res = SourceResult("omf", "Many (modelled)", "Global")
    today = dt.datetime.now(dt.timezone.utc).date()
    # Daily modelled values: an incremental refresh needs only the
    # latest couple of days, not a fresh week every cycle. A long gap
    # still backfills up to the API's practical window.
    past_days = max(2, min(92, (today - since.date()).days + 2))
    chunks = [MODELLED_RIVERS[i:i + 25]
              for i in range(0, len(MODELLED_RIVERS), 25)]

    def one(index_chunk):
        i, chunk = index_chunk
        try:
            payload = fetch_json(
                "https://flood-api.open-meteo.com/v1/flood",
                params={"latitude": ",".join(str(s[4]) for s in chunk),
                        "longitude": ",".join(str(s[5]) for s in chunk),
                        "daily": "river_discharge",
                        "past_days": past_days, "forecast_days": 1},
                timeout=12, retries=2)
        except FetchError as exc:
            # One chunk failing must not blank every modelled country.
            log.warning("GloFAS chunk %s failed: %s", i, exc)
            return [], {}, None
        stations, readings = parse_openmeteo_flood(payload, chunk, today)
        n = sum(len(v) for v in readings.values())
        return stations, readings, (f"glofas_chunk_{i}", payload, n)

    failed_chunks = 0
    for stations, readings, raw in _parallel(
            list(enumerate(chunks)), one, max_workers=4):
        if raw is None:
            failed_chunks += 1
            continue
        res.stations.extend(stations)
        res.readings.update(readings)
        res.bronze_rows += sum(len(v) for v in readings.values())
        res.raw.append(raw)
    if failed_chunks and res.stations:
        res.warning = (f"{failed_chunks} modelled-river group(s) did not "
                       "answer this cycle; their last good data is kept.")
    if not res.stations:
        raise FetchError("the source took too long to answer (timeout)")
    return res


# ------------------------------------------------------------------ registry
SOURCE_META: dict[str, dict[str, str]] = {
    "ea": {"name": "UK Environment Agency", "country": "United Kingdom",
           "continent": "Europe",
           "endpoint": "environment.data.gov.uk/flood-monitoring",
           "reference": "Typical-range high + max on record"},
    "ie": {"name": "OPW waterlevel.ie", "country": "Ireland",
           "continent": "Europe", "endpoint": "waterlevel.ie",
           "reference": "None published in feed"},
    "de": {"name": "Pegelonline (WSV)", "country": "Germany",
           "continent": "Europe", "endpoint": "pegelonline.wsv.de",
           "reference": "Mean high water (MHW) where published"},
    "us": {"name": "USGS Water Services", "country": "United States",
           "continent": "North America",
           "endpoint": "waterservices.usgs.gov/nwis/iv",
           "reference": "None in instantaneous-values feed"},
    "ca": {"name": "Environment and Climate Change Canada",
           "country": "Canada", "continent": "North America",
           "endpoint": "api.weather.gc.ca hydrometric-realtime",
           "reference": "None in realtime feed"},
    "au": {"name": "Bureau of Meteorology", "country": "Australia",
           "continent": "Oceania", "endpoint": "bom.gov.au/waterdata",
           "reference": "None in KiWIS level series"},
    "br": {"name": "ANA telemetria", "country": "Brazil",
           "continent": "South America",
           "endpoint": "telemetriaws1.ana.gov.br/ServiceANA",
           "reference": "None in telemetria feed"},
    "th": {"name": "ThaiWater / HII", "country": "Thailand",
           "continent": "Asia", "endpoint": "api-v3.thaiwater.net",
           "reference": "Bank level + critical level (m MSL)"},
    "pl": {"name": "IMGW-PIB", "country": "Poland", "continent": "Europe",
           "endpoint": "danepubliczne.imgw.pl/api/data/hydro",
           "reference": "Warning + alarm levels"},
    "cz": {"name": "CHMI open data", "country": "Czechia",
           "continent": "Europe", "endpoint": "opendata.chmi.cz/hydrology",
           "reference": "Flood activity levels SPA1/SPA3"},
    "fi": {"name": "SYKE hydrology API", "country": "Finland",
           "continent": "Europe",
           "endpoint": "rajapinnat.ymparisto.fi Hydrologiarajapinta",
           "reference": "None published in feed", "cadence": "daily"},
    "se": {"name": "SMHI hydro observations", "country": "Sweden",
           "continent": "Europe",
           "endpoint": "opendata-download-hydroobs.smhi.se",
           "reference": "Measured discharge, no reference level"},
    "nz": {"name": "GWRC Hilltop", "country": "New Zealand",
           "continent": "Oceania", "endpoint": "hilltop.gw.govt.nz",
           "reference": "None published in feed"},
    "omf": {"name": "GloFAS modelled discharge (Open-Meteo)",
            "country": "Many (modelled)", "continent": "Global",
            "endpoint": "flood-api.open-meteo.com",
            "reference": "Modelled, not a gauge; no reference level",
            "cadence": "daily"},
}

# Publish pace per source, measured live 2026-12-27. stale_after_hours
# is when silence stops being "agency publishes slowly" and becomes
# "agency data is old" in the dashboard/quality checks.
# refresh_minutes > 0 is ONLY used when SMART_CADENCE=true (opt-in).
# By default every source below is checked every 3-minute cycle.
_PACE: dict[str, dict[str, Any]] = {
    "ea": {"publish_label": "gauges every 15 minutes", "stale_after_hours": 6},
    "ie": {"publish_label": "gauges about every 15 minutes", "stale_after_hours": 6},
    "de": {"publish_label": "gauges every 15 minutes", "stale_after_hours": 6},
    "pl": {"publish_label": "hourly snapshot; history builds run by run",
           "stale_after_hours": 6, "refresh_minutes": 15},
    "cz": {"publish_label": "gauges about every 10 minutes", "stale_after_hours": 6},
    "fi": {"publish_label": "daily levels", "stale_after_hours": 96,
           "refresh_minutes": 360},
    "se": {"publish_label": "measured discharge, 15-minute (some gauges lag hours)",
           "stale_after_hours": 24},
    "th": {"publish_label": "telemetry, hourly graphs", "stale_after_hours": 24},
    "us": {"publish_label": "gauges every 15 minutes (some publish hours late)",
           "stale_after_hours": 12},
    "ca": {"publish_label": "gauges every 5-15 minutes (some lag hours)",
           "stale_after_hours": 12},
    "au": {"publish_label": "hourly series that can lag a day or more",
           "stale_after_hours": 96, "refresh_minutes": 30,
           "overlap_hours": 96},
    "nz": {"publish_label": "stage every 5 minutes (feed can lag an hour)",
           "stale_after_hours": 24},
    "br": {"publish_label": "telemetry, about every 15-60 minutes",
           "stale_after_hours": 12},
    "omf": {"publish_label": "daily modelled discharge, not a gauge",
            "stale_after_hours": 96, "refresh_minutes": 360},
}
for _key, _pace in _PACE.items():
    SOURCE_META[_key].update(_pace)

# Incremental windows are capped for fast sources: a gauge silent for
# a week must not make every cycle re-download a week (the shipped
# sample + stored history already cover the past; explicit backfill
# via --since is uncapped).
for _key in ("ea", "ie", "us", "br", "th"):
    SOURCE_META[_key]["max_window_days"] = 3

# Stagger order inside a cycle: the four feeds that timed out on a
# home connection (UK, Ireland, US, Brazil) start first with the
# whole bandwidth headroom; the rest start a few seconds apart so
# fourteen agencies never burst at once.
STAGGER_ORDER = ["ea", "ie", "us", "br", "de", "ca", "th", "cz",
                 "nz", "se", "pl", "au", "fi", "omf"]

FETCHERS: dict[str, Callable[..., SourceResult]] = {
    "ie": fetch_ie, "de": fetch_de, "us": fetch_us,
    "ca": fetch_ca, "au": fetch_au, "br": fetch_br,
    "th": fetch_th, "pl": fetch_pl, "cz": fetch_cz, "fi": fetch_fi,
    "se": fetch_se, "nz": fetch_nz, "omf": fetch_omf,
}


def enabled_sources() -> list[str]:
    keys = [k.strip().lower() for k in CONFIG.sources.split(",") if k.strip()]
    return [k for k in keys if k in SOURCE_META] or ["ea"]
