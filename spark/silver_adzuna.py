"""PySpark silver transformation for Adzuna.

Maps Adzuna's structured job records into the SAME silver schema as every other
source for the warehouse loader and dbt, normalizes
salary to annual USD, infers is_remote from the text, and extracts skills from
the job description via a keyword vocabulary into the posting-skill bridge.

Output goes to a source-partitioned path (silver/jobs/source=Adzuna/...) so it
sits alongside other sources without overwriting them.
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


def main(run_date: date) -> None:
    spark = build_spark("Adzuna")
    raw = read_bronze(spark, "Adzuna", run_date)

    base = raw.select(
        posting_id(optional_col(raw, "id"), "adzuna-").alias("posting_id"),
        F.lit("Adzuna").alias("source"),
        F.trim(optional_col(raw, "title")).alias("title"),
        F.trim(optional_col(raw, "company.display_name")).alias("company"),
        F.trim(optional_col(raw, "location.display_name")).alias("location_raw"),
        optional_col(raw, "salary_min").cast("double").alias("salary_min_src"),
        optional_col(raw, "salary_max").cast("double").alias("salary_max_src"),
        F.try_to_timestamp(optional_col(raw, "created")).alias("posted_at"),
        F.coalesce(
            F.try_to_timestamp(optional_col(raw, "updated_at")),
            F.try_to_timestamp(optional_col(raw, "updated")),
        ).alias("source_updated_at"),
        "ingested_at",
        "ingestion_date",
        optional_col(raw, "redirect_url").cast("string").alias("job_url"),
        optional_col(raw, "description").alias("description"),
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
                    F.coalesce(F.col("description"), F.lit("")),
                )
            ).contains("remote"),
        )
    )

    matched = F.array_distinct(
        F.array_compact(
            F.array(
                *[
                    F.when(
                        F.lower(F.coalesce(F.col("description"), F.lit(""))).contains(s),
                        F.lit(s),
                    )
                    for s in SKILL_VOCAB
                ]
            )
        )
    )
    write_silver(norm, matched, "Adzuna", run_date)
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="ingestion date (YYYY-MM-DD)")
    main(date.fromisoformat(parser.parse_args().date))
