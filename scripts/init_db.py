"""Create the floodwatch PostgreSQL database + role and write .env.

Asks for the postgres admin password once (hidden input). If PostgreSQL
is unreachable, leaves config alone so the SQLite fallback is used.
Never overwrites an existing .env DATABASE_URL.
"""
from __future__ import annotations

import getpass
import os
import secrets
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV = ROOT / ".env"


def main() -> int:
    if ENV.exists() and "DATABASE_URL=" in ENV.read_text(encoding="utf-8"):
        print(".env already has DATABASE_URL; leaving it unchanged.")
        return 0
    try:
        import psycopg2
        from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
    except ImportError:
        print("psycopg2 not installed; using SQLite fallback.")
        return 0
    password = getpass.getpass(
        "PostgreSQL 'postgres' password (press Enter to skip and use SQLite): ")
    if not password:
        print("Skipped. FloodWatch will use the local SQLite warehouse.")
        return 0
    app_password = secrets.token_urlsafe(18)
    try:
        conn = psycopg2.connect(host="localhost", port=5432, dbname="postgres",
                                user="postgres", password=password, connect_timeout=5)
    except Exception as exc:
        print(f"Could not connect to PostgreSQL ({exc}). Using SQLite fallback.")
        return 0
    conn.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname='floodwatch'")
        if cur.fetchone():
            cur.execute("ALTER ROLE floodwatch WITH LOGIN PASSWORD %s", (app_password,))
        else:
            cur.execute("CREATE ROLE floodwatch WITH LOGIN PASSWORD %s", (app_password,))
        cur.execute("SELECT 1 FROM pg_database WHERE datname='floodwatch'")
        if not cur.fetchone():
            cur.execute("CREATE DATABASE floodwatch OWNER floodwatch "
                        "ENCODING 'UTF8' TEMPLATE template0")
    conn.close()
    url = f"postgresql+psycopg2://floodwatch:{app_password}@localhost:5432/floodwatch"
    with ENV.open("a", encoding="utf-8") as fh:
        fh.write(f"\nDATABASE_URL={url}\n")
    print("PostgreSQL warehouse ready: database 'floodwatch'. Wrote DATABASE_URL to .env")
    return 0


if __name__ == "__main__":
    sys.exit(main())
