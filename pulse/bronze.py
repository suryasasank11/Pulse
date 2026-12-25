"""Writes raw source payloads to the bronze layer (local disk or S3).

Bronze = exactly what we received, byte-for-byte, untouched, partitioned by
source and ingestion date. Parsing and cleaning happen later in the silver
layer, so the raw record is always available to reprocess.
"""

from __future__ import annotations

import os
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import unquote

from .config import settings


def _bronze_prefix(source: str, logical_date: date) -> str:
    return f"bronze/source={source}/ingestion_date={logical_date.isoformat()}/"


def _s3_client():
    import boto3

    if not settings.s3_bucket:
        raise RuntimeError("DATA_LAKE_BACKEND=s3 but S3_BUCKET is not set")
    return boto3.client("s3", region_name=settings.aws_region)


def write_bronze(payload: bytes, source: str, logical_date: date) -> str:
    """Land each distinct payload once per source and logical date."""
    key = f"{_bronze_prefix(source, logical_date)}{sha256(payload).hexdigest()}.json"
    if settings.data_lake_backend == "s3":
        return _write_s3(payload, key)
    return _write_local(payload, key)


def _write_local(payload: bytes, key: str) -> str:
    path = Path(settings.data_lake_root) / key
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        return str(path)

    # Publish a complete file atomically, even if two writers land the same bytes.
    # The winning file's modification time records the first landing in local mode.
    with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
        temp_path = Path(temp.name)
        try:
            temp.write(payload)
            temp.close()
            os.link(temp_path, path)
        except FileExistsError:
            pass
        finally:
            temp.close()
            temp_path.unlink()
    return str(path)


def _write_s3(payload: bytes, key: str) -> str:
    from botocore.exceptions import ClientError

    s3 = _s3_client()
    try:
        s3.put_object(
            Bucket=settings.s3_bucket,
            Key=key,
            Body=payload,
            IfNoneMatch="*",
            Metadata={"ingested-at": datetime.now(timezone.utc).isoformat()},
        )
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
    return f"s3://{settings.s3_bucket}/{key}"


def bronze_batches(source: str, logical_date: date) -> list[tuple[str, str | None]]:
    """Return Spark-readable paths and their persisted UTC landing times."""
    prefix = _bronze_prefix(source, logical_date)
    legacy_name = f"{source}.json"
    if settings.data_lake_backend == "s3":
        s3 = _s3_client()
        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket=settings.s3_bucket, Prefix=prefix, Delimiter="/"
        )
        batches = []
        for page in pages:
            for item in page.get("Contents", []):
                key = item["Key"]
                if not key.endswith(".json"):
                    continue
                ingested_at = None
                if key.rsplit("/", 1)[-1] != legacy_name:
                    obj = s3.head_object(Bucket=settings.s3_bucket, Key=key)
                    ingested_at = obj["Metadata"]["ingested-at"]
                batches.append((f"s3a://{settings.s3_bucket}/{key}", ingested_at))
        return batches

    return [
        (
            # Hadoop Path escapes the raw path itself, including '=' in partitions.
            unquote(path.resolve().as_uri()),
            None
            if path.name == legacy_name
            else datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(),
        )
        for path in sorted((Path(settings.data_lake_root) / prefix).glob("*.json"))
    ]
