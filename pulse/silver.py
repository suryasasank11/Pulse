"""Shared Spark batch metadata and posting-version selection."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path
from urllib.parse import unquote

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from pulse.bronze import bronze_batches
from pulse.config import settings

JOB_COLUMNS = (
    "posting_id",
    "source",
    "title",
    "company",
    "location_raw",
    "salary_min_usd",
    "salary_max_usd",
    "salary_avg_usd",
    "is_remote",
    "job_url",
    "posted_at",
)
VERSION_COLUMNS = ("ingestion_date", "source_updated_at", "ingested_at", "version_id")


def build_spark(source: str) -> SparkSession:
    builder = SparkSession.builder.appName(f"pulse-silver-{source.lower()}")
    if settings.data_lake_backend == "s3":
        builder = (
            builder.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", ""))
            .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", ""))
            .config("spark.hadoop.fs.s3a.endpoint", f"s3.{settings.aws_region}.amazonaws.com")
            .config("spark.hadoop.fs.s3a.endpoint.region", settings.aws_region)
            .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def optional_col(df: DataFrame, name: str):
    schema = df.schema
    for part in name.split("."):
        if not isinstance(schema, StructType) or part not in schema.fieldNames():
            return F.lit(None)
        schema = schema[part].dataType
    return F.col(name)


def posting_id(column, prefix=""):
    value = F.trim(column.cast("string"))
    return F.when(F.length(value) > 0, F.concat(F.lit(prefix), value))


def read_bronze(spark: SparkSession, source: str, run_date: date) -> DataFrame:
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    batches = bronze_batches(source, run_date)
    if not batches:
        raise FileNotFoundError(f"No bronze batches for {source} on {run_date}")
    paths = [path for path, _ in batches]
    entries = [
        expression
        for path, timestamp in batches
        for expression in (F.lit(path.rsplit("/", 1)[-1]), F.lit(timestamp).cast("string"))
    ]
    file_name = F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1)
    return (
        spark.read.option("multiLine", "true")
        .json(paths)
        .withColumn("ingested_at", F.to_timestamp(F.element_at(F.create_map(*entries), file_name)))
        .withColumn("ingestion_date", F.lit(run_date.isoformat()))
    )


def write_silver(jobs: DataFrame, skills, source: str, run_date: date) -> None:
    normalized_skills = F.transform(
        skills.cast("array<string>"), lambda skill: F.lower(F.trim(skill))
    )
    skill_set = F.array_sort(
        F.array_distinct(F.filter(normalized_skills, lambda skill: F.length(skill) > 0))
    )
    candidates = (
        jobs.where(F.col("posting_id").isNotNull())
        .withColumn("skills", F.coalesce(skill_set, F.array().cast("array<string>")))
        .withColumn(
            "version_id",
            F.sha2(
                F.to_json(
                    F.struct(*JOB_COLUMNS, "skills"),
                    {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"},
                ),
                256,
            ),
        )
    )
    # Keep this ordering aligned with dbt/models/staging/stg_jobs.sql.
    precedence = Window.partitionBy("posting_id").orderBy(
        F.coalesce(
            "source_updated_at", "ingested_at", F.to_timestamp("ingestion_date")
        ).desc_nulls_last(),
        F.col("ingested_at").desc_nulls_last(),
        F.col("ingestion_date").desc_nulls_last(),
        F.col("version_id").desc_nulls_last(),
    )
    winners = candidates.withColumn("rank", F.row_number().over(precedence)).where("rank = 1")

    base = (
        f"s3a://{settings.s3_bucket}"
        if settings.data_lake_backend == "s3"
        else unquote(Path(settings.data_lake_root).resolve().as_uri())
    )
    partition = f"ingestion_date={run_date}"
    if source != "RemoteOK":
        partition = f"source={source}/{partition}"
    winners.select(*JOB_COLUMNS, *VERSION_COLUMNS).write.mode("overwrite").parquet(
        f"{base}/silver/jobs/{partition}"
    )
    winners.select(
        "posting_id", "ingestion_date", "version_id", F.explode("skills").alias("skill")
    ).write.mode("overwrite").parquet(f"{base}/silver/job_skills/{partition}")
