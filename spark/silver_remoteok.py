"""PySpark silver transformation for RemoteOK.

Reads raw bronze JSON from S3, cleans + standardizes it, normalizes salary to
annual USD, explodes skills into the posting-skill bridge shape, deduplicates by
the posting's natural id, and writes Parquet to the silver layer.

Hardened for reliability:
  * schema-safe: never assumes a field exists (RemoteOK omits empty fields),
  * explicit S3A credentials read from the env (the same keys boto3 used),
  * loud, flushed progress prints so failures are visible in the logs.

Run via the Docker image in spark/Dockerfile.
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import functions as F

from pulse.silver import build_spark, optional_col, posting_id, read_bronze, write_silver


def main(run_date: date) -> None:
    spark = build_spark("RemoteOK")
    raw = read_bronze(spark, "RemoteOK", run_date)

    # Drop RemoteOK's leading {"legal": ...} element (it has no job title).
    jobs = raw.filter(optional_col(raw, "position").isNotNull())

    cleaned = jobs.select(
        posting_id(optional_col(jobs, "id")).alias("posting_id"),
        F.lit("RemoteOK").alias("source"),
        F.trim(optional_col(jobs, "position")).alias("title"),
        F.trim(optional_col(jobs, "company")).alias("company"),
        F.coalesce(F.trim(optional_col(jobs, "location")), F.lit("Remote")).alias("location_raw"),
        optional_col(jobs, "tags").alias("tags"),
        optional_col(jobs, "salary_min").cast("double").alias("salary_min_src"),
        optional_col(jobs, "salary_max").cast("double").alias("salary_max_src"),
        F.try_to_timestamp(optional_col(jobs, "date")).alias("posted_at"),
        F.try_to_timestamp(optional_col(jobs, "updated_at")).alias("source_updated_at"),
        "ingested_at",
        "ingestion_date",
        optional_col(jobs, "url").cast("string").alias("job_url"),
    )

    # Normalize salary to annual USD; 0/null means unknown.
    norm = (
        cleaned.withColumn(
            "salary_min_usd",
            F.when(F.col("salary_min_src") > 0, F.col("salary_min_src")),
        )
        .withColumn(
            "salary_max_usd",
            F.when(F.col("salary_max_src") > 0, F.col("salary_max_src")),
        )
        .withColumn(
            "salary_avg_usd",
            F.when(
                F.col("salary_min_usd").isNotNull() & F.col("salary_max_usd").isNotNull(),
                (F.col("salary_min_usd") + F.col("salary_max_usd")) / 2.0,
            ).otherwise(F.coalesce("salary_min_usd", "salary_max_usd")),
        )
        .withColumn("is_remote", F.lit(True))
    )

    matched = F.col("tags")
    write_silver(norm, matched, "RemoteOK", run_date)
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="ingestion date (YYYY-MM-DD)")
    main(date.fromisoformat(parser.parse_args().date))
