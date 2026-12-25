"""Writes raw source payloads to the bronze layer (local disk or S3).

Bronze = exactly what we received, byte-for-byte, untouched, partitioned by
source and ingestion date. Parsing and cleaning happen later in the silver
layer, so the raw record is always available to reprocess.
"""

from __future__ import annotations

import os
from contextlib import closing
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import unquote

from .config import settings


def _bronze_prefix(source: str, logical_date: date) -> str:
    return f"bronze/source={source}/ingestion_date={logical_date.isoformat()}/"


def _batch_filename(payload: bytes) -> str:
    return f"{sha256(payload).hexdigest()}.json"


def _s3_client():
    import boto3

    if not settings.s3_bucket:
        raise RuntimeError("DATA_LAKE_BACKEND=s3 but S3_BUCKET is not set")
    return boto3.client("s3", region_name=settings.aws_region)


def write_bronze(payload: bytes, source: str, logical_date: date) -> str:
    """Land each distinct payload once per source and logical date."""
    prefix = _bronze_prefix(source, logical_date)
    key = prefix + _batch_filename(payload)
    legacy_key = f"{prefix}{source}.json"
    if settings.data_lake_backend == "s3":
        return _write_s3(payload, key, legacy_key)

    legacy_path = Path(settings.data_lake_root) / legacy_key
    if legacy_path.is_file() and legacy_path.read_bytes() == payload:
        return str(legacy_path)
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


def _read_s3_batch(s3, key: str) -> bytes | None:
    try:
        response = s3.get_object(Bucket=settings.s3_bucket, Key=key)
    except s3.exceptions.NoSuchKey:
        return None
    with closing(response["Body"]) as body:
        return body.read()


def _write_s3(payload: bytes, key: str, legacy_key: str) -> str:
    from botocore.exceptions import ClientError

    s3 = _s3_client()
    if _read_s3_batch(s3, legacy_key) == payload:
        return f"s3://{settings.s3_bucket}/{legacy_key}"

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
        return _s3_batches(prefix, prefix + legacy_name)

    partition = Path(settings.data_lake_root) / prefix
    paths = sorted(partition.glob("*.json"))
    legacy_path = partition / legacy_name
    # An earlier replay may already have stored the same legacy bytes under a digest.
    legacy_copy = None
    if legacy_path in paths and len(paths) > 1:
        legacy_copy = partition / _batch_filename(legacy_path.read_bytes())

    return [
        (
            # Hadoop Path escapes the raw path itself, including '=' in partitions.
            unquote(path.resolve().as_uri()),
            None
            if path == legacy_path
            else datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat(),
        )
        for path in paths
        if path != legacy_copy
    ]


def _s3_batches(prefix: str, legacy_key: str) -> list[tuple[str, str | None]]:
    s3 = _s3_client()
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=settings.s3_bucket, Prefix=prefix, Delimiter="/"
    )
    keys = [item["Key"] for page in pages for item in page.get("Contents", [])]
    keys = [key for key in keys if key.endswith(".json")]
    legacy_copy = None
    if legacy_key in keys and len(keys) > 1:
        legacy_payload = _read_s3_batch(s3, legacy_key)
        if legacy_payload is not None:
            legacy_copy = prefix + _batch_filename(legacy_payload)

    batches = []
    for key in keys:
        if key == legacy_copy:
            continue
        ingested_at = None
        if key != legacy_key:
            obj = s3.head_object(Bucket=settings.s3_bucket, Key=key)
            ingested_at = obj["Metadata"]["ingested-at"]
        batches.append((f"s3a://{settings.s3_bucket}/{key}", ingested_at))
    return batches
