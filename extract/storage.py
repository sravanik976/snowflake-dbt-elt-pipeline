"""
Thin abstraction over the landing zone and the watermark state file so the
same code runs against S3 in AWS and a local folder on a laptop / in CI.
"""
from __future__ import annotations

import io
import json
import os
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.parquet as pq


def _is_s3(uri: str) -> bool:
    return uri.startswith("s3://")


def _split_s3(uri: str) -> tuple[str, str]:
    u = urlparse(uri)
    return u.netloc, u.path.lstrip("/")


def _s3():
    import boto3
    return boto3.client("s3", region_name=os.getenv("AWS_REGION"))


class Landing:
    def __init__(self, root_uri: str):
        self.root = root_uri.rstrip("/")

    def write_parquet(self, relative_key: str, table: pa.Table) -> str:
        uri = f"{self.root}/{relative_key}"
        if _is_s3(uri):
            buf = io.BytesIO()
            pq.write_table(table, buf, compression="snappy")
            bucket, key = _split_s3(uri)
            _s3().put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
        else:
            path = Path(uri)
            path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(table, path, compression="snappy")
        return uri


class WatermarkStore:
    """
    Keeps {table: iso-timestamp} in a small JSON document. Written only after
    a table's files have all landed, so a failed run is simply re-run.
    """

    def __init__(self, uri: str):
        self.uri = uri

    def _read(self) -> dict:
        if _is_s3(self.uri):
            bucket, key = _split_s3(self.uri)
            client = _s3()
            try:
                body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
            except client.exceptions.NoSuchKey:
                return {}
            return json.loads(body)
        p = Path(self.uri)
        return json.loads(p.read_text()) if p.exists() else {}

    def _write(self, state: dict) -> None:
        payload = json.dumps(state, indent=2, sort_keys=True)
        if _is_s3(self.uri):
            bucket, key = _split_s3(self.uri)
            _s3().put_object(Bucket=bucket, Key=key, Body=payload.encode())
        else:
            p = Path(self.uri)
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_suffix(".tmp")
            tmp.write_text(payload)
            tmp.replace(p)

    def get(self, table: str) -> datetime | None:
        value = self._read().get(table)
        return datetime.fromisoformat(value) if value else None

    def set(self, table: str, value: datetime) -> None:
        state = self._read()
        state[table] = value.isoformat()
        self._write(state)
