# FloodWatch — River Flood Gauge Data Platform

FloodWatch is a production-style data engineering pipeline over **raw,
untouched river-gauge and rainfall data from rivers all around the
world**. It fetches live public gauge readings and weather
**automatically** (built-in scheduler, every 3 minutes by default),
lands them untouched in a data lake, cleans them through proper
layers, checks data quality, builds level/trend marts in a warehouse,
detects rapid rises, raises early-warning alerts, and serves a
dashboard with an offline world map answering one question:
**which rivers are rising dangerously, where, and how fast?**

> **Safety note:** FloodWatch is an informational tool over public data.
> It is **not** an official warning system. Always follow official
> flood warnings for your area. "Typical high" on the dashboard is the
> agency's published typical-range high for each gauge — it is **not**
> an official danger level, and FloodWatch never invents one.

## Architecture

```
Data Sources (55 countries)  Python Ingestion      Data Lake (S3 / local)
River gauge APIs  ──┐   API extraction     ──►   raw ─► processed ─► curated
Rainfall API      ──┤   Retry + backoff          (untouched payloads,
Weather data      ──┘   Incremental loading       Parquet clean + marts)
                        Per-source isolation
                              │
                              ▼
Apache Spark / PySpark          PostgreSQL Warehouse
Cleaning · Transformation  ──►  Analytical tables · Historical trends
Aggregation · Rise rates        (SQLite fallback for zero setup)
                              │
        Airflow (orchestration, DAGs shipped)   Grafana (monitoring,
        built-in scheduler for localhost        dashboards shipped)
                              │
                              ▼
Analytics Dashboard (localhost:8002)
River levels · Rainfall · Historical trends · Threshold alerts
```

### What runs natively on localhost vs provided-ready

| Component | Localhost default | Enable the real thing |
|---|---|---|
| Ingestion (retry, incremental) | ✅ runs natively | — |
| Data lake raw/processed/curated | ✅ zones on local disk | Set `LAKE_BACKEND=s3` + bucket/keys in `.env` for Amazon S3 or MinIO |
| Spark transforms | ✅ same rules via local pandas/pyarrow engine, engine recorded per run | Install Java 17+ JDK, `pip install -r requirements-spark.txt`, set `TRANSFORM_ENGINE=spark` |
| PostgreSQL warehouse | ✅ primary (setup creates the `floodwatch` database) | SQLite fallback if Postgres is absent |
| Airflow orchestration | ✅ built-in scheduler starts with the server (3-minute default, pause/resume in dashboard) | Real DAGs in `airflow/dags/`; run Airflow via Docker/WSL (below) |
| Grafana monitoring | ✅ built-in dashboard pipeline panel | Dashboard JSON + provisioning in `grafana/`; `docker compose up -d` for Grafana + Postgres |

Nothing heavy is forced: the basic run needs only Python.

## Data sources — rivers all around the world (raw, public, no key)

Every inhabited continent is covered: **210 stations in 55 countries**
in the shipped sample. Real agency gauges where an open feed exists;
**modelled discharge** (clearly labelled) for major rivers without one.

### Real gauges

| Country | Continent | Source | Reference levels |
|---|---|---|---|
| United Kingdom | Europe | Environment Agency flood-monitoring API | Typical-range high + max on record |
| Ireland | Europe | OPW waterlevel.ie | None in feed |
| Germany | Europe | Pegelonline (WSV) | Mean high water (MHW) where published |
| Poland | Europe | IMGW-PIB public data | **Warning + alarm levels** |
| Czechia | Europe | ČHMÚ open data | **Flood activity levels SPA1/SPA3** |
| Finland | Europe | SYKE hydrology API (daily level) | None in feed |
| Sweden | Europe | SMHI hydro observations (measured discharge, m³/s) | None in feed |
| Thailand | Asia | ThaiWater / Hydro-Informatics Institute | **Bank level + critical level (m MSL)** |
| United States | North America | USGS Water Services | None in instantaneous feed |
| Canada | North America | Environment and Climate Change Canada GeoMet | None in realtime feed |
| Australia | Oceania | Bureau of Meteorology water data (KiWIS) | None in level series |
| New Zealand | Oceania | Greater Wellington Regional Council Hilltop | None in feed |
| Brazil | South America | ANA telemetria | None in telemetria feed |

### Modelled discharge (labelled, never presented as gauges)

Major rivers in countries with no verified open gauge feed — much of
**Africa** (Nile, Congo, Niger, Zambezi, Orange, Limpopo, Senegal,
Volta, Okavango, Rufiji, Shire, Juba, Shebelle, Omo, Chari, Ubangi,
Kasai, Benue, Blue/White Nile…), **Asia's great rivers** (Ganges,
Brahmaputra, Godavari, Krishna, Mahanadi, Indus, Mekong, Yangtze,
Yellow, Pearl, Irrawaddy, Red, Amur, Tigris, Euphrates), and great
rivers elsewhere (Danube, Volga, Dnieper, Rhône, Loire, Seine, Po,
Ebro, Tagus, Paraná, Orinoco, Magdalena, Mackenzie, Yukon, Fraser,
Fly, Sepik, Waikato, Clutha…) show **daily modelled river discharge
(m³/s) from GloFAS via the Open-Meteo Flood API**. On the map these
are ringed diamonds with a "Modelled discharge" badge; gauge stations
are circles. Modelled values are estimates from a hydrological model,
not measurements — treat them as situational awareness, not readings.

**Antarctica has no rivers or gauges**, so it has no stations — that
is stated plainly rather than faked.

**Honest gaps:** India's CWC flood portal geo-blocks non-Indian IPs
and has no documented public API; Bangladesh FFWC and South Africa
DWS returned 403 when re-probed on 2026-12-27; the Netherlands
endpoint has moved; Norway NVE HydAPI needs a free API key (401
without one). France's Hub'Eau answered again on that re-probe, but
no French gauge adapter ships yet, so French rivers remain modelled
until one is built and verified. Those rivers are
covered by modelled discharge above, and the adapter interface
(`pipeline/sources.py`) is where real feeds plug in when a
machine-readable route exists. Nothing is fabricated, and
reference/warning/danger levels are only ever the agency's own
published values.

All levels are normalised to metres (USGS feet, Pegelonline/ANA/
IMGW/ČHMÚ/SYKE centimetres, Hilltop millimetres converted), discharge
to m³/s, timestamps stored in UTC and shown in each station's local
timezone. Every station carries its source attribution. One source
failing never blocks the others — per-source health is recorded every
run, and the dashboard lists all 55 covered countries individually
(modelled countries named, never hidden inside one card) in plain
words, always keeping last good data visible after a timeout.

- **Rainfall + weather:** Open-Meteo forecast API
  (`api.open-meteo.com`) — hourly precipitation and temperature per
  station location, past days plus forecast. Rain first, rise after:
  the dashboard joins them.

A **real fetched sample** ships in `sample_data/` (UK payloads plus
`global_sample.json` for the rest of the world, with `manifest.json`
sources and fetch dates) so the full pipeline and world map work
offline immediately. It is labelled sample everywhere until the first
live run lands — which the built-in scheduler starts automatically
about a minute after the server starts.

## Live + automated

- The **built-in scheduler starts with the server**: first live run
  after ~45 seconds, then every `FETCH_INTERVAL_MINUTES` (default 3).
  Pause/resume from the dashboard header or Pipeline view; the next
  run countdown and the last cycle duration are always visible. If a
  run is still going at the next tick, that tick is skipped (never
  queued and never overlapped) and the dashboard says so.
- **Everything is checked every 3 minutes — no exceptions by
  default.** Every enabled river source (Australia, Poland, Finland
  and GloFAS modelled discharge included) and rainfall are attempted
  on every cycle, with incremental requests only, so any new data
  lands that cycle. **Checking every 3 minutes is not the same as
  every agency publishing every 3 minutes:** each agency publishes at
  its own pace (many gauges every 15 minutes, some hourly, Finland
  and modelled discharge daily). Each country card therefore shows
  both when it was last checked and its newest-data age truthfully,
  so a daily country never pretends to be 3-minute fresh. If an
  agency rate-limits FloodWatch (HTTP 429), FloodWatch honours its
  `Retry-After`, shows last good data in plain words, and checks it
  again next cycle — it is never dropped from the rotation.
  `SMART_CADENCE=true` in `.env` is an opt-in escape hatch that
  restores slower checking for slow-publishing sources and rainfall;
  it is off by default.
- **Source health lists every covered country individually — all
  55.** Modelled-discharge countries are named one by one with a
  modelled badge, grouped/filterable by continent and searchable;
  they are never collapsed into one aggregate card. Per country you
  see stations (gauge/modelled split), stored readings, newest-data
  age, source name and health status, and the listed count reconciles
  with the dashboard country total.
- **A failed fetch never zeroes a country.** If a source times out
  (the United States/USGS feed included), its gauges, stored readings
  and newest-data age stay visible with a plain "last fetch timed
  out — showing last good data, retrying automatically" warning.
  USGS sites are fetched in small parallel chunks over an incremental
  window with bounded timeouts, so one slow group degrades honestly
  while the other US gauges still update; a failed chunk retries
  against USGS's alternate public host. Total simultaneous requests
  across all sources are capped (10 by default) — measured live,
  single requests answer in seconds while unbounded bursts time out
  on a home connection — sources start staggered (the UK, Ireland,
  US and Brazil feeds first, with the whole bandwidth headroom, the
  rest a few seconds apart), retries use backoff with jitter, and a
  source that fails fast gets one sooner retry inside the same cycle
  instead of waiting a full 3 minutes. Incremental windows for fast
  sources are capped at 3 days so a long-silent gauge never makes
  every cycle re-download a week; explicit backfill is uncapped.
  Ireland falls back to the newest reading in its latest-values feed
  when a month CSV is slow. Each country card shows when it was last
  checked, its last successful fetch, and when the next retry happens.
- **Freshness is judged against each agency's own publish pace.**
  Every country card explains itself in plain words: a daily source
  (Finland, modelled discharge) whose newest reading is a day old is
  normal and says so; Australia's hourly series can lag a day or
  more. It is still checked every cycle like everything else; the
  lag is the agency's, not the checking schedule's. But a
  15-minute gauge source silent well past its pace is flagged
  "Agency data old" — a slow-publishing country never looks broken,
  and a genuinely failing one never looks fine.
- **Speed:** sources fetch in parallel, weather is batched, station
  metadata is cached/persisted, only new or changed rows are written,
  and gold/quality read a recent warehouse window instead of all
  history. A typical incremental cycle is designed to finish well
  inside the 3-minute interval; the first run or a long-gap backfill
  takes longer, and the dashboard shows the measured duration.
- Loading is **incremental** (per-gauge watermarks) and **idempotent**
  (re-runs never duplicate readings or alerts). Retries use backoff;
  a failed source is recorded and skipped, and the dashboard keeps
  serving last good data with freshness indicators.
- The dashboard **auto-refreshes every 15 seconds**; new readings and
  alerts appear without reloading. **Run pipeline now** triggers an
  immediate background run.
- Coverage is configurable: `SOURCES=ea,ie,de,pl,cz,fi,se,th,us,ca,au,nz,br,omf` and
  `STATIONS_PER_SOURCE=12` in `.env` (major rivers / catchment spread
  by default, so runs stay minutes, not hours).

## Dashboard

World map (offline Natural Earth land shapes bundled in the app — no
tile server needed) with true equirectangular alignment: markers sit
exactly on their real locations. The latitude/longitude scale is
anchored to the viewport — panning moves the world under a fixed
scale whose labels are recomputed for the visible region, and the
kilometre scale bar updates truthfully with zoom. Scroll to zoom
centred on the cursor, drag to pan, double-click or pinch to zoom,
reset button, hover tooltips, click a marker for that river. Circles are level
gauges (m), diamonds are discharge (m³/s), ringed diamonds are
modelled discharge. Continent chips with counts (Europe, Asia,
Africa, North America, South America, Oceania), country filter and
instant search; danger-ranked gauge cards/list in a strict,
equitable column grid — every column gets a fair proportionate
share of the actual list width (gauge, place, level/discharge with
published-reference context, 24h change, rise rate, rainfall,
latest, status when wide; fewer columns, still proportionate, as
the list narrows), same column positions every row, fixed-width
status pills, no empty void in the middle — where level, rise,
rainfall and status are always fully visible,
top to bottom of the page. Station names are understandable in
English: Thai gauges use ThaiWater's own English place fields (e.g.
"Kh.103 Mu Mon, Udon Thani" on the Huai Luang) with the original
Thai name as a small secondary label, and river names use their
English forms (Rhine, Danube, Vistula, Elbe…); search matches
English and original names, with or without accents; station detail with a clearly readable level/discharge +
rainfall chart in both light and dark mode, warning/danger/reference
lines labelled; alerts view; pipeline view with automation state,
plain-words run messages, per-country source health, quality checks
and run history. Navigation is hash-routed (`#map`, `#gauges`,
`#alerts`, `#pipeline`) with back/forward support, views keep their
state when switching, and the layout is full-width responsive from
phone to ultrawide with no sideways scroll.

## Quick start (Windows, beginner steps)

1. Install **Python 3.11+** from python.org (tick "Add python.exe to PATH").
   PostgreSQL 16 is recommended; without it, a local SQLite file is used.
2. Extract the zip anywhere, e.g. `C:\FloodWatch`.
3. Double-click **`setup-floodwatch.bat`**. It creates a virtual
   environment, installs requirements, asks once for your PostgreSQL
   `postgres` password to create the `floodwatch` database (press Enter
   to skip and use SQLite), and seeds the sample data.
4. Double-click **`start-floodwatch.bat`**.
5. Open **http://localhost:8002**.
6. Automation starts by itself: the first live worldwide run begins
   about a minute after the server starts, then repeats every
   3 minutes. **Run pipeline now** fetches immediately instead.

## Pipeline commands

Run from the project folder with the virtual environment active
(`.venv\Scripts\activate` on Windows):

```
python -m pipeline.cli seed-sample     # load shipped sample, run pipeline
python -m pipeline.cli run-all         # fetch live -> transform -> quality -> alerts
python -m pipeline.cli fetch           # raw extraction into lake raw zone only
python -m pipeline.cli backfill --days 30
python -m pipeline.cli status          # warehouse counts + last run
python -m pipeline.cli schedule        # built-in scheduler loop (3-minute default)
```

Loading is **incremental** (per-gauge watermarks; only new readings are
fetched) and **idempotent** (re-running never duplicates). Every run is
recorded with rows per layer, per-source health, the transform engine
actually used, and a plain-words quality verdict.

## Updating an existing install

Your data survives: extract the new zip into a new folder, run
`setup-floodwatch.bat` there (it reuses your existing `floodwatch`
PostgreSQL database; schema migrations are additive and the original
UK gauges keep their ids and history), then `start-floodwatch.bat`.
The world sample seeds alongside your existing data on first run if
the warehouse is empty; otherwise automation simply starts adding
worldwide gauges on its first live run.

## How the layers work

- **Raw zone** — untouched API payloads + fetch metadata (source,
  fetched-at, checksum). Nothing is edited here, ever.
- **Processed zone** — cleaned Parquet: standardised station/river
  names, parsed timestamps, deduplicated readings, weather tables.
  Bad rows (impossible levels, missing values, duplicate timestamps,
  single-point spike glitches) go to **quarantine with reasons** —
  never silently dropped, never silently loaded.
- **Curated zone** — analytics-ready Parquet marts: current level per
  gauge, rise rate, 24h change, rainfall sums, danger ranking.
- **Warehouse** — PostgreSQL analytical tables (`stations`, `readings`,
  `weather`, `station_current`, `alerts`, `pipeline_runs`,
  `quality_checks`, `quarantine`, `watermarks`) for historical trends
  and the dashboard/Grafana queries.

## Data quality

Every run checks: stations/readings present, quarantine rate,
per-station freshness/staleness, duplicate timestamps, null levels,
stuck sensors (identical level for 24h+), and weather coverage.
Results are stored per run and shown on the dashboard with a
pass/warn/fail verdict.

## Alert logic (plain words)

- **Above danger/alarm level** — level at or above the agency's own
  published danger level, where published (Poland alarm, Czechia
  SPA3, Thailand critical level). Severe.
- **Above warning level** — level at or above the agency's published
  warning level, where published (Poland warning, Czechia SPA1).
- **Above reference high** — level above the agency's published
  reference high (UK typical-range high, German mean high water,
  Thai bank level; severe near max-on-record).
- **Rapid rise** — level rising at or above `RAPID_RISE_M_PER_H`
  (default 0.10 m/hour, least-squares slope over the last 6 hours).
- **Projected typical high** — at the current rise rate, the gauge
  reaches its typical high within `PROJECTION_HOURS` (default 12).
- **Rapid discharge rise** — discharge up 50% or more in 24 hours
  (modelled stations say so in the message).

Thresholds are never invented: stations without a published reference
rely on rise-rate rules. Alerts are deduplicated per station + rule +
day, refreshed while the condition holds, and resolved automatically
when it clears.

## Enabling the heavy components later

**Amazon S3 data lake:** create a bucket, put `LAKE_BACKEND=s3`,
`S3_BUCKET=...` and your AWS keys in `.env` (see `.env.example`).
MinIO works too via `S3_ENDPOINT_URL=http://localhost:9000`.
Zones become `s3://bucket/floodwatch/raw|processed|curated`.

**Apache Spark:** install a Java 17+ JDK, then
`pip install -r requirements-spark.txt` and set
`TRANSFORM_ENGINE=spark` in `.env`. Jobs live in
`pipeline/spark_jobs.py` and apply identical rules (shared constants);
run history records which engine actually ran.

**Airflow:** DAGs are in `airflow/dags/floodwatch_dag.py`
(ingest → transform/quality/alerts → status, every 3 minutes). Easiest localhost
route is Docker: run an Airflow image with this project folder mounted
and `FLOODWATCH_HOME` pointing at it, or use WSL2 + `pip install
apache-airflow` and copy the DAG into your Airflow `dags/` folder.
Until then, `python -m pipeline.cli schedule` is the built-in scheduler,
and Windows Task Scheduler can call `run-all` on any schedule.

**Grafana:** `docker compose up -d` starts PostgreSQL + Grafana with
the FloodWatch monitoring dashboard provisioned (run status, quality
verdict, active alerts, freshness, quarantine, per-country source health). Open
http://localhost:3000 (admin/admin). Point `DATABASE_URL` at that
Postgres if you want the pipeline to write there.

## Configuration

Copy `.env.example` to `.env` and adjust: warehouse URL, lake backend,
transform engine, enabled countries (`SOURCES`), gauges per source
(`STATIONS_PER_SOURCE`), watched UK station references
(`STATION_REFS`), history days, scheduler on/off and interval, and
alert thresholds. No secrets in code; `.env` is never shipped.

## Project structure

```
app/            FastAPI dashboard API + built frontend (app/static)
frontend/       React + TypeScript + Tailwind dashboard source
pipeline/       sources.py (worldwide adapters) · ingest.py · lake.py
                transform.py · spark_jobs.py · scheduler.py
                quality.py · alerts.py · runner.py · cli.py
airflow/dags/   production Airflow DAGs
grafana/        monitoring dashboard JSON + provisioning
sample_data/    real fetched raw sample + manifest (labelled)
scripts/        init_db.py (PostgreSQL warehouse setup)
tests/          pytest suite
docker-compose.yml   optional Grafana + PostgreSQL
setup-floodwatch.bat / start-floodwatch.bat
```

## Languages

Python 69.9% · TypeScript 26.2% · CSS 3.7% · HTML 0.1%
