"""FloodWatch configuration. Everything comes from environment variables
(or a local .env file created by the setup script). No secrets in code."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _load_dotenv() -> None:
    env_file = ROOT / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


_load_dotenv()


def _f(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def _i(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def _b(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


@dataclass
class Config:
    # Warehouse. PostgreSQL is the documented primary (see README);
    # SQLite is the zero-setup fallback when DATABASE_URL is not set.
    database_url: str = field(
        default_factory=lambda: os.environ.get(
            "DATABASE_URL", f"sqlite:///{(ROOT / 'floodwatch.db').as_posix()}"
        )
    )
    # Data lake zones: local disk by default, Amazon S3 / MinIO via config.
    lake_backend: str = field(default_factory=lambda: os.environ.get("LAKE_BACKEND", "local"))
    lake_local_dir: Path = field(
        default_factory=lambda: Path(os.environ.get("LAKE_LOCAL_DIR", ROOT / "data_lake"))
    )
    s3_bucket: str = field(default_factory=lambda: os.environ.get("S3_BUCKET", ""))
    s3_prefix: str = field(default_factory=lambda: os.environ.get("S3_PREFIX", "floodwatch"))
    s3_endpoint_url: str = field(default_factory=lambda: os.environ.get("S3_ENDPOINT_URL", ""))
    aws_region: str = field(default_factory=lambda: os.environ.get("AWS_REGION", "ap-south-1"))

    # Transform engine: auto | pandas | spark
    engine: str = field(default_factory=lambda: os.environ.get("TRANSFORM_ENGINE", "auto"))

    # Sources
    ea_base_url: str = field(
        default_factory=lambda: os.environ.get(
            "EA_BASE_URL", "https://environment.data.gov.uk/flood-monitoring"
        )
    )
    openmeteo_url: str = field(
        default_factory=lambda: os.environ.get(
            "OPENMETEO_URL", "https://api.open-meteo.com/v1/forecast"
        )
    )
    # Comma-separated station references to watch. Empty = stations already
    # known in the warehouse (seeded from the shipped sample), else discover.
    station_refs: str = field(default_factory=lambda: os.environ.get("STATION_REFS", ""))
    discover_limit: int = field(default_factory=lambda: _i("DISCOVER_LIMIT", 40))
    history_days: int = field(default_factory=lambda: _i("HISTORY_DAYS", 7))
    fetch_interval_minutes: int = field(default_factory=lambda: _i("FETCH_INTERVAL_MINUTES", 3))
    # Worldwide sources: comma-separated adapter keys to enable.
    # ea=UK ie=Ireland de=Germany pl=Poland cz=Czechia fi=Finland
    # th=Thailand us=USA ca=Canada au=Australia nz=New Zealand
    # br=Brazil omf=modelled discharge (GloFAS) for major rivers in
    # Asia/Africa/Americas/Europe/Oceania without an open gauge feed
    sources: str = field(default_factory=lambda: os.environ.get(
        "SOURCES", "ea,ie,de,pl,cz,fi,se,th,us,ca,au,nz,br,omf"))
    stations_per_source: int = field(
        default_factory=lambda: _i("STATIONS_PER_SOURCE", 12))
    # Built-in automation: scheduler starts with the server by default.
    scheduler_enabled: bool = field(default_factory=lambda: os.environ.get(
        "SCHEDULER_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off"))
    scheduler_interval_seconds: int = field(
        default_factory=lambda: _i("SCHEDULER_INTERVAL_SECONDS", 0))  # 0 = use minutes
    scheduler_first_delay_seconds: int = field(
        default_factory=lambda: _i("SCHEDULER_FIRST_DELAY_SECONDS", 45))

    @property
    def scheduler_interval(self) -> int:
        if self.scheduler_interval_seconds > 0:
            return self.scheduler_interval_seconds
        return max(30, self.fetch_interval_minutes * 60)
    request_delay_seconds: float = field(default_factory=lambda: _f("REQUEST_DELAY_SECONDS", 0.02))
    # A 3-minute cycle cannot wait through several 45-90s requests.
    # Individual requests and each whole source are bounded; a slow
    # source is marked honestly and retried next cycle instead of
    # holding every other country hostage.
    request_timeout_seconds: int = field(
        default_factory=lambda: _i("REQUEST_TIMEOUT_SECONDS", 30))
    source_deadline_seconds: int = field(
        default_factory=lambda: _i("SOURCE_DEADLINE_SECONDS", 75))
    # Whole fetch phase budget inside the 3-minute cycle: staggered
    # sources + one sooner retry for failed sources must fit in this.
    fetch_budget_seconds: int = field(
        default_factory=lambda: _i("FETCH_BUDGET_SECONDS", 130))
    weather_deadline_seconds: int = field(
        default_factory=lambda: _i("WEATHER_DEADLINE_SECONDS", 25))
    max_retries: int = field(default_factory=lambda: _i("MAX_RETRIES", 2))
    # Default rule, chosen explicitly by the user: EVERYTHING is
    # checked every cycle — every enabled river source (including
    # Australia, Poland, Finland and modelled discharge) and rainfall.
    # Agencies still publish at their own pace; checking more often
    # only means new data lands as soon as it exists. SMART_CADENCE=true
    # is an opt-in escape hatch that restores slower checking for
    # slow-publishing sources/weather using the two settings below.
    smart_cadence: bool = field(
        default_factory=lambda: _b("SMART_CADENCE", False))
    weather_refresh_minutes: int = field(
        default_factory=lambda: _i("WEATHER_REFRESH_MINUTES", 30))
    daily_source_refresh_hours: int = field(
        default_factory=lambda: _i("DAILY_SOURCE_REFRESH_HOURS", 6))

    # Alert / quality thresholds (plain, configurable, honestly labelled)
    rapid_rise_m_per_h: float = field(default_factory=lambda: _f("RAPID_RISE_M_PER_H", 0.10))
    spike_jump_m: float = field(default_factory=lambda: _f("SPIKE_JUMP_M", 0.75))
    projection_hours: float = field(default_factory=lambda: _f("PROJECTION_HOURS", 12.0))
    stale_hours: float = field(default_factory=lambda: _f("STALE_HOURS", 6.0))

    port: int = field(default_factory=lambda: _i("PORT", 8002))
    sample_dir: Path = field(default_factory=lambda: ROOT / "sample_data")


CONFIG = Config()
