"""PySpark silver transformation for USAJobs.

USAJobs nests the useful fields under MatchedObjectDescriptor and returns salary
as an array (PositionRemuneration). We map into the SAME silver schema as every
other source, keep only annual ('PA') pay so hourly rates don't pollute salary
stats, infer is_remote / telework from the text, and extract skills from the
qualification summary into the posting-skill bridge.
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import functions as F

from pulse.silver import build_spark, optional_col, posting_id, read_bronze, write_silver

SKILL_VOCAB = [
    "python",
    "java",
    "javascript",
    "typescript",
    "go",
    "scala",
    "rust",
    "ruby",
    "c++",
    "sql",
    "aws",
    "gcp",
    "azure",
    "kubernetes",
    "docker",
    "terraform",
    "linux",
    "spark",
    "airflow",
    "kafka",
    "hadoop",
    "snowflake",
    "dbt",
    "databricks",
    "pytorch",
    "tensorflow",
    "keras",
    "pandas",
    "numpy",
    "react",
    "angular",
    "vue",
    "django",
    "flask",
    "fastapi",
    "postgres",
    "postgresql",
    "mysql",
    "mongodb",
    "redis",
    "tableau",
    "power bi",
    "looker",
    "etl",
    "machine learning",
    "deep learning",
    "nlp",
]

D = "MatchedObjectDescriptor"


def main(run_date: date) -> None:
    spark = build_spark("USAJobs")
    raw = read_bronze(spark, "USAJobs", run_date)

    if D not in raw.columns:
        raise SystemExit(f"expected '{D}' in payload; got {raw.columns}")

    pay = F.col(f"{D}.PositionRemuneration").getItem(0)
    is_annual = pay.getField("RateIntervalCode") == F.lit("PA")
    base = raw.select(
        posting_id(optional_col(raw, "MatchedObjectId"), "usajobs-").alias("posting_id"),
        F.lit("USAJobs").alias("source"),
        F.trim(F.col(f"{D}.PositionTitle")).alias("title"),
        F.trim(F.col(f"{D}.OrganizationName")).alias("company"),
        F.trim(F.col(f"{D}.PositionLocationDisplay")).alias("location_raw"),
        F.when(is_annual, pay.getField("MinimumRange").cast("double")).alias("salary_min_src"),
        F.when(is_annual, pay.getField("MaximumRange").cast("double")).alias("salary_max_src"),
        F.try_to_timestamp(optional_col(raw, f"{D}.PublicationStartDate")).alias("posted_at"),
        F.coalesce(
            F.try_to_timestamp(optional_col(raw, f"{D}.LastModifiedDate")),
            F.try_to_timestamp(optional_col(raw, "LastModifiedDate")),
        ).alias("source_updated_at"),
        "ingested_at",
        "ingestion_date",
        optional_col(raw, f"{D}.PositionURI").cast("string").alias("job_url"),
        F.col(f"{D}.QualificationSummary").alias("summary"),
    ).filter(F.col("title").isNotNull())

    norm = (
        base.withColumn(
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
        .withColumn(
            "is_remote",
            F.lower(
                F.concat_ws(
                    " ",
                    F.coalesce(F.col("title"), F.lit("")),
                    F.coalesce(F.col("location_raw"), F.lit("")),
                    F.coalesce(F.col("summary"), F.lit("")),
                )
            ).rlike("remote|telework"),
        )
    )

    matched = F.array_distinct(
        F.array_compact(
            F.array(
                *[
                    F.when(
                        F.lower(F.coalesce(F.col("summary"), F.lit(""))).contains(s),
                        F.lit(s),
                    )
                    for s in SKILL_VOCAB
                ]
            )
        )
    )
    write_silver(norm, matched, "USAJobs", run_date)
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="ingestion date (YYYY-MM-DD)")
    main(date.fromisoformat(parser.parse_args().date))
