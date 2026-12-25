"""Load one silver date partition into the PostgreSQL landing tables."""

import pandas as pd
from psycopg2 import sql
from psycopg2.extras import execute_values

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
    "ingestion_date",
)
SKILL_COLUMNS = ("posting_id", "skill", "ingestion_date")


def load_raw_partition(conn, run_date, jobs: pd.DataFrame, skills: pd.DataFrame, schema="raw"):
    tables = (
        ("raw_jobs", jobs, JOB_COLUMNS, ("source_updated_at", "ingested_at", "version_id")),
        ("raw_job_skills", skills, SKILL_COLUMNS, ("version_id",)),
    )
    with conn, conn.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        # Serialize replacements of the same partition, including concurrent retries.
        cur.execute(
            "SELECT pg_advisory_xact_lock(hashtext(%s), %s::date - date '1970-01-01')",
            (schema, run_date),
        )
        for table, frame, required, optional in tables:
            relation = sql.Identifier(schema, table)
            cur.execute(
                sql.SQL("DELETE FROM {} WHERE ingestion_date = %s").format(relation),
                (run_date,),
            )
            if frame.empty:
                continue
            # Parquet written before versioning has only the required columns.
            frame = frame.assign(**{column: None for column in optional if column not in frame})
            frame = frame[list(required + optional)].astype(object)
            frame = frame.where(pd.notnull(frame), None)
            execute_values(
                cur,
                sql.SQL("INSERT INTO {} ({}) VALUES %s").format(
                    relation, sql.SQL(", ").join(map(sql.Identifier, frame.columns))
                ),
                list(frame.itertuples(index=False, name=None)),
            )
