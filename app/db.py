"""Warehouse schema + access (SQLAlchemy Core).

PostgreSQL is the primary warehouse; SQLite works through the same code
when DATABASE_URL points at it. Schema creation is idempotent.
"""
from __future__ import annotations

import datetime as dt
import json
from typing import Any, Iterable

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    delete,
    func,
    insert,
    select,
    update,
)
from sqlalchemy.engine import Engine

from .config import CONFIG

metadata = MetaData()

pipeline_runs = Table(
    "pipeline_runs", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("finished_at", DateTime(timezone=True)),
    Column("trigger", String(40), nullable=False, default="manual"),
    Column("engine", String(40), nullable=False, default="pandas"),
    Column("status", String(20), nullable=False, default="running"),
    Column("rows_bronze", Integer, default=0),
    Column("rows_silver", Integer, default=0),
    Column("rows_quarantine", Integer, default=0),
    Column("rows_gold", Integer, default=0),
    Column("quality_verdict", String(20), default=""),
    Column("message", Text, default=""),
)

raw_payloads = Table(
    "raw_payloads", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("source", String(60), nullable=False),
    Column("fetched_at", DateTime(timezone=True), nullable=False),
    Column("uri", Text, nullable=False),
    Column("row_count", Integer, default=0),
    Column("byte_count", Integer, default=0),
    Column("checksum", String(64), default=""),
    Column("is_sample", Boolean, default=False),
)

stations = Table(
    "stations", metadata,
    Column("station_id", String(60), primary_key=True),
    Column("name", String(200), nullable=False),
    Column("river", String(200), default=""),
    Column("catchment", String(200), default=""),
    Column("town", String(200), default=""),
    Column("region", String(200), default=""),
    Column("lat", Float),
    Column("lon", Float),
    Column("typical_low_m", Float),
    Column("typical_high_m", Float),
    Column("max_on_record_m", Float),
    Column("datum_m", Float),
    Column("source", String(60), default="ea"),
    Column("country", String(80), default=""),
    Column("continent", String(40), default=""),
    Column("timezone", String(60), default="UTC"),
    Column("reference_label", String(120), default=""),
    Column("warning_m", Float),
    Column("danger_m", Float),
    Column("attribution", String(200), default=""),
    # level = measured water level (m); discharge = modelled river
    # discharge (m3/s, clearly labelled, e.g. GloFAS via Open-Meteo)
    Column("value_kind", String(20), default="level"),
    # Source-specific series identifier (e.g. EA measure id). Persisting
    # it avoids a station-detail request for every known gauge cycle.
    Column("measure_id", String(160), default=""),
    # Original agency-language name (secondary label) when the primary
    # display name is an English form, e.g. Thai-script station names.
    Column("name_original", String(300), default=""),
    Column("updated_at", DateTime(timezone=True)),
)

readings = Table(
    "readings", metadata,
    Column("station_id", String(60), primary_key=True),
    Column("ts", DateTime(timezone=True), primary_key=True),
    Column("level_m", Float, nullable=False),
    Column("flow_cms", Float),
)

weather = Table(
    "weather", metadata,
    Column("cell_key", String(40), primary_key=True),
    Column("ts", DateTime(timezone=True), primary_key=True),
    Column("precipitation_mm", Float),
    Column("temperature_c", Float),
    Column("lat", Float),
    Column("lon", Float),
)

station_weather = Table(
    "station_weather", metadata,
    Column("station_id", String(60), primary_key=True),
    Column("cell_key", String(40), nullable=False),
)

quarantine = Table(
    "quarantine", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("run_id", Integer),
    Column("source", String(60), default=""),
    Column("station_id", String(60), default=""),
    Column("ts_raw", String(80), default=""),
    Column("reason", String(80), nullable=False),
    Column("payload", Text, default=""),
)

quality_checks = Table(
    "quality_checks", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("run_id", Integer, nullable=False),
    Column("check_name", String(80), nullable=False),
    Column("status", String(10), nullable=False),
    Column("detail", Text, default=""),
    Column("value", Float),
)

alerts = Table(
    "alerts", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("station_id", String(60), nullable=False),
    Column("rule", String(60), nullable=False),
    Column("severity", String(20), nullable=False),
    Column("message", Text, nullable=False),
    Column("value", Float),
    Column("threshold", Float),
    Column("dedupe_key", String(200), unique=True, nullable=False),
    Column("first_seen", DateTime(timezone=True), nullable=False),
    Column("last_seen", DateTime(timezone=True), nullable=False),
    Column("active", Boolean, default=True),
)

watermarks = Table(
    "watermarks", metadata,
    Column("source_key", String(200), primary_key=True),
    Column("watermark_ts", DateTime(timezone=True), nullable=False),
    Column("updated_at", DateTime(timezone=True)),
)

station_current = Table(
    "station_current", metadata,
    Column("station_id", String(60), primary_key=True),
    Column("latest_ts", DateTime(timezone=True)),
    Column("latest_level_m", Float),
    Column("typical_high_m", Float),
    Column("pct_of_typical_high", Float),
    Column("rise_m_per_h", Float),
    Column("change_24h_m", Float),
    Column("rain_24h_mm", Float),
    Column("rain_72h_mm", Float),
    Column("hours_to_typical_high", Float),
    Column("status", String(30), default="normal"),
    Column("latest_flow_cms", Float),
    Column("computed_at", DateTime(timezone=True)),
)

source_health = Table(
    "source_health", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("run_id", Integer),
    Column("source", String(60), nullable=False),
    Column("country", String(80), default=""),
    Column("status", String(20), nullable=False, default="ok"),
    Column("stations", Integer, default=0),
    Column("readings", Integer, default=0),
    Column("latest_reading_ts", DateTime(timezone=True)),
    Column("message", Text, default=""),
    Column("checked_at", DateTime(timezone=True)),
)

_engine: Engine | None = None


def get_engine(url: str | None = None) -> Engine:
    global _engine
    if _engine is None or url:
        target = url or CONFIG.database_url
        kwargs: dict[str, Any] = {}
        if target.startswith("sqlite"):
            # The scheduler writes while the dashboard reads every 30 s.
            # WAL + a generous busy timeout stop "database is locked"
            # errors surfacing when a run starts (seen on Windows).
            from sqlalchemy import event

            kwargs["connect_args"] = {"timeout": 30, "check_same_thread": False}
            eng = create_engine(target, future=True, **kwargs)

            @event.listens_for(eng, "connect")
            def _sqlite_pragmas(dbapi_conn, _rec):  # noqa: ANN001
                cur = dbapi_conn.cursor()
                cur.execute("PRAGMA journal_mode=WAL")
                cur.execute("PRAGMA busy_timeout=30000")
                cur.execute("PRAGMA synchronous=NORMAL")
                cur.close()

            if url:
                return eng
            _engine = eng
            return _engine
        if target.startswith("postgresql"):
            # Worldwide station names carry accents (e.g. German gauges);
            # never let a non-UTF8 client encoding reject them.
            kwargs["connect_args"] = {"client_encoding": "utf8"}
        eng = create_engine(target, future=True, **kwargs)
        if url:
            return eng
        _engine = eng
    return _engine


_MIGRATIONS = {
    "stations": {
        "country": "VARCHAR(80) DEFAULT ''",
        "continent": "VARCHAR(40) DEFAULT ''",
        "timezone": "VARCHAR(60) DEFAULT 'UTC'",
        "reference_label": "VARCHAR(120) DEFAULT ''",
        "warning_m": "FLOAT",
        "danger_m": "FLOAT",
        "attribution": "VARCHAR(200) DEFAULT ''",
        "value_kind": "VARCHAR(20) DEFAULT 'level'",
        "measure_id": "VARCHAR(160) DEFAULT ''",
        "name_original": "VARCHAR(300) DEFAULT ''",
    },
    "readings": {"flow_cms": "FLOAT"},
    "station_current": {"latest_flow_cms": "FLOAT"},
}


_initialised: set[int] = set()


def init_db(engine: Engine | None = None) -> Engine:
    """Create schema + additive migrations. Existing readings/alerts and
    the original UK stations are preserved (country backfilled).
    Runs once per engine — calling it on every API poll (the old
    behaviour) took write locks constantly and could collide with a
    pipeline run starting."""
    from sqlalchemy import inspect, text

    eng = engine or get_engine()
    if id(eng) in _initialised:
        return eng
    metadata.create_all(eng)
    insp = inspect(eng)
    with eng.begin() as conn:
        for table, cols in _MIGRATIONS.items():
            if not insp.has_table(table):
                continue
            existing = {c["name"] for c in insp.get_columns(table)}
            for col, ddl in cols.items():
                if col not in existing:
                    conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {col} {ddl}"))
        if insp.has_table("stations"):
            conn.execute(text(
                "UPDATE stations SET country='United Kingdom', continent='Europe', "
                "timezone='Europe/London', "
                "reference_label='Typical-range high (UK Environment Agency)', "
                "attribution='UK Environment Agency flood-monitoring API' "
                "WHERE (country IS NULL OR country='') AND source='ea'"))
            conn.execute(text(
                "UPDATE stations SET value_kind='level' "
                "WHERE value_kind IS NULL OR value_kind=''"))
            # English display names: rename stored Thai-script stations
            # in place (readings/history untouched, original kept as
            # the secondary label) and give known rivers English forms.
            try:
                from pipeline.names import (THAI_RIVERS,
                                            THAI_STATION_ENGLISH, has_thai)
                for sid, (en_name, en_river) in THAI_STATION_ENGLISH.items():
                    conn.execute(text(
                        "UPDATE stations SET name_original="
                        "CASE WHEN name_original IS NULL OR name_original='' "
                        "THEN name ELSE name_original END, "
                        "name=:name, river=:river "
                        "WHERE station_id=:sid"),
                        {"name": en_name, "river": en_river, "sid": sid})
                for row in conn.execute(text(
                        "SELECT station_id, name, river, catchment "
                        "FROM stations WHERE source='th'")).fetchall():
                    sid, nm, rv, catch = row[0], row[1] or "", row[2] or "", row[3] or ""
                    if has_thai(nm) and sid not in THAI_STATION_ENGLISH:
                        en_river = THAI_RIVERS.get(rv, "")
                        if not en_river and catch and not has_thai(catch):
                            basin = catch.replace(" Basin", "").strip()
                            en_river = f"{basin} River" if basin else ""
                        en_name = (f"{en_river} gauge, Thailand"
                                   if en_river else "Thailand gauge")
                        conn.execute(text(
                            "UPDATE stations SET name_original=:orig, "
                            "name=:name, river=:river WHERE station_id=:sid"),
                            {"orig": nm, "name": en_name,
                             "river": en_river, "sid": sid})
                    elif has_thai(rv):
                        conn.execute(text(
                            "UPDATE stations SET river=:river "
                            "WHERE station_id=:sid"),
                            {"river": THAI_RIVERS.get(rv, ""), "sid": sid})
            except Exception:
                pass  # naming backfill must never block startup
            # Backfill EA measure ids from shipped-sample raw payload
            # names already recorded in existing warehouses.
            if insp.has_table("raw_payloads"):
                import re
                for (uri,) in conn.execute(text(
                        "SELECT uri FROM raw_payloads "
                        "WHERE source='ea' AND uri LIKE '%sample_readings_%'")):
                    match = re.search(
                        r"sample_readings_(.+?)_\d{6}\.json$", str(uri))
                    if not match:
                        continue
                    measure_id = match.group(1)
                    station_id = measure_id.split("-level-", 1)[0]
                    conn.execute(text(
                        "UPDATE stations SET measure_id=:measure "
                        "WHERE station_id=:station "
                        "AND (measure_id IS NULL OR measure_id='')"),
                        {"measure": measure_id, "station": station_id})
        # Additive indexes for country health, freshness and incremental
        # windows. Existing data is untouched.
        for stmt in (
            "CREATE INDEX IF NOT EXISTS ix_stations_country ON stations(country)",
            "CREATE INDEX IF NOT EXISTS ix_stations_source ON stations(source)",
            "CREATE INDEX IF NOT EXISTS ix_readings_ts ON readings(ts)",
            "CREATE INDEX IF NOT EXISTS ix_weather_ts ON weather(ts)",
            "CREATE INDEX IF NOT EXISTS ix_source_health_source_id "
            "ON source_health(source, id)",
            "CREATE INDEX IF NOT EXISTS ix_raw_payloads_source_fetched "
            "ON raw_payloads(source, fetched_at)",
        ):
            try:
                conn.execute(text(stmt))
            except Exception:
                # A very old partial schema may not have every table yet;
                # metadata.create_all above is the authority.
                pass
    _initialised.add(id(eng))
    return eng


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def aware(value: Any) -> dt.datetime | None:
    if value is None:
        return None
    if isinstance(value, str):
        value = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    return value


def rows_as_dicts(rows: Iterable[Any]) -> list[dict[str, Any]]:
    out = []
    for r in rows:
        d = dict(r._mapping)
        for k, v in d.items():
            if isinstance(v, dt.datetime):
                d[k] = aware(v).isoformat() if aware(v) else None
        out.append(d)
    return out


def upsert(engine: Engine, table: Table, records: list[dict[str, Any]], pk: list[str]) -> int:
    """Insert-or-update on the primary key, chunked, identical on
    SQLite/PostgreSQL. The old delete-per-row version held a write
    transaction open for tens of thousands of statements, locking the
    dashboard out while a run was starting."""
    if not records:
        return 0
    cols = set(table.c.keys())
    clean = [{k: v for k, v in rec.items() if k in cols} for rec in records]
    # de-duplicate within the batch on the pk (last wins)
    seen: dict[tuple, dict[str, Any]] = {}
    for rec in clean:
        seen[tuple(rec.get(c) for c in pk)] = rec
    clean = list(seen.values())
    dialect = engine.dialect.name
    # Larger bulk chunks, while staying below SQLite's bound-variable
    # limit for wide tables. This is materially faster than 1,000-row
    # chunks on a home Windows PC and identical on PostgreSQL.
    width = max(1, len(clean[0]))
    chunk_size = max(250, min(5000, 20000 // width))
    with engine.begin() as conn:
        for i in range(0, len(clean), chunk_size):
            chunk = clean[i:i + chunk_size]
            if dialect == "sqlite":
                from sqlalchemy.dialects.sqlite import insert as d_insert
            elif dialect == "postgresql":
                from sqlalchemy.dialects.postgresql import insert as d_insert
            else:  # pragma: no cover - generic fallback
                for rec in chunk:
                    cond = None
                    for col in pk:
                        c = table.c[col] == rec[col]
                        cond = c if cond is None else (cond & c)
                    conn.execute(delete(table).where(cond))
                conn.execute(insert(table), chunk)
                continue
            stmt = d_insert(table).values(chunk)
            update_cols = {c: stmt.excluded[c] for c in chunk[0] if c not in pk}
            if update_cols:
                stmt = stmt.on_conflict_do_update(index_elements=pk, set_=update_cols)
            else:
                stmt = stmt.on_conflict_do_nothing(index_elements=pk)
            conn.execute(stmt)
    return len(clean)


def count(engine: Engine, table: Table) -> int:
    with engine.connect() as conn:
        return int(conn.execute(select(func.count()).select_from(table)).scalar() or 0)


def dumps(obj: Any) -> str:
    return json.dumps(obj, default=str)
