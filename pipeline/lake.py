"""Data-lake storage abstraction: raw -> processed -> curated zones.

Localhost default: zones are folders on local disk.
Production option: Amazon S3 (or S3-compatible MinIO) via LAKE_BACKEND=s3
plus S3_BUCKET / S3_ENDPOINT_URL and standard AWS credentials in .env.
The pipeline only ever talks to this interface, so switching is config-only.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
from pathlib import Path
from typing import Any

from app.config import CONFIG

ZONES = ("raw", "processed", "curated")


class LocalLake:
    backend = "local"

    def __init__(self, root: Path):
        self.root = Path(root)
        for zone in ZONES:
            (self.root / zone).mkdir(parents=True, exist_ok=True)

    def put_bytes(self, key: str, data: bytes) -> str:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return str(path)

    def get_bytes(self, key: str) -> bytes:
        return (self.root / key).read_bytes()

    def exists(self, key: str) -> bool:
        return (self.root / key).exists()

    def list_keys(self, prefix: str) -> list[str]:
        base = self.root / prefix
        if not base.exists():
            return []
        return sorted(
            str(p.relative_to(self.root)).replace("\\", "/")
            for p in base.rglob("*") if p.is_file()
        )


class S3Lake:
    backend = "s3"

    def __init__(self, bucket: str, prefix: str, endpoint_url: str = "", region: str = ""):
        import boto3  # optional at runtime; only needed for the S3 backend

        kwargs: dict[str, Any] = {}
        if endpoint_url:
            kwargs["endpoint_url"] = endpoint_url
        if region:
            kwargs["region_name"] = region
        self.client = boto3.client("s3", **kwargs)
        self.bucket = bucket
        self.prefix = prefix.strip("/")

    def _key(self, key: str) -> str:
        return f"{self.prefix}/{key}" if self.prefix else key

    def put_bytes(self, key: str, data: bytes) -> str:
        self.client.put_object(Bucket=self.bucket, Key=self._key(key), Body=data)
        return f"s3://{self.bucket}/{self._key(key)}"

    def get_bytes(self, key: str) -> bytes:
        obj = self.client.get_object(Bucket=self.bucket, Key=self._key(key))
        return obj["Body"].read()

    def exists(self, key: str) -> bool:
        try:
            self.client.head_object(Bucket=self.bucket, Key=self._key(key))
            return True
        except Exception:
            return False

    def list_keys(self, prefix: str) -> list[str]:
        paginator = self.client.get_paginator("list_objects_v2")
        keys: list[str] = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=self._key(prefix)):
            for obj in page.get("Contents", []):
                k = obj["Key"]
                if self.prefix and k.startswith(self.prefix + "/"):
                    k = k[len(self.prefix) + 1:]
                keys.append(k)
        return sorted(keys)


def get_lake():
    if CONFIG.lake_backend.lower() == "s3":
        if not CONFIG.s3_bucket:
            raise RuntimeError(
                "LAKE_BACKEND=s3 but S3_BUCKET is not set. "
                "Set it in .env (see .env.example) or use LAKE_BACKEND=local."
            )
        return S3Lake(CONFIG.s3_bucket, CONFIG.s3_prefix, CONFIG.s3_endpoint_url, CONFIG.aws_region)
    return LocalLake(CONFIG.lake_local_dir)


def put_raw_json(lake, source: str, name: str, payload: Any,
                 fetched_at: dt.datetime) -> dict[str, Any]:
    """Land an untouched payload in the raw zone with fetch metadata."""
    body = json.dumps(payload).encode("utf-8")
    day = fetched_at.strftime("%Y-%m-%d")
    stamp = fetched_at.strftime("%H%M%S")
    key = f"raw/{source}/{day}/{name}_{stamp}.json"
    uri = lake.put_bytes(key, body)
    meta = {
        "source": source,
        "key": key,
        "uri": uri,
        "fetched_at": fetched_at.isoformat(),
        "byte_count": len(body),
        "checksum": hashlib.sha256(body).hexdigest(),
    }
    lake.put_bytes(key + ".meta.json", json.dumps(meta, indent=1).encode("utf-8"))
    return meta


def put_parquet(lake, zone: str, name: str, frame) -> str:
    """Write a pandas DataFrame as Parquet into processed/curated zone."""
    buf = io.BytesIO()
    frame.to_parquet(buf, index=False)
    key = f"{zone}/{name}.parquet"
    return lake.put_bytes(key, buf.getvalue())
