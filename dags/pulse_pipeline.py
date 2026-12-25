"""End-to-end Pulse pipeline: extract -> silver -> load -> dbt.

Extract and load run in-process (the pulse package is in the Airflow image).
Silver runs the existing pulse-spark image as a sibling container via the
mounted Docker socket, so the Spark/Java environment is reused as-is.
"""

from __future__ import annotations

import os
from datetime import date

import pendulum
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator

SOURCES = ("remoteok", "adzuna", "usajobs")
SPARK_IMAGE = "pulse-spark"
DBT_DIR = "/usr/local/airflow/dbt"
# dbt's profile is written fresh at task runtime (see _dbt_bash) into this dir,
# so we never depend on a host-provided profiles.yml or its encoding.
DBT_PROFILES_DIR = "/tmp/pulse_dbt"


def _spark_env() -> dict[str, str]:
    keys = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_REGION", "S3_BUCKET")
    env = {k: os.environ[k] for k in keys if k in os.environ}
    env["DATA_LAKE_BACKEND"] = os.environ.get("DATA_LAKE_BACKEND", "s3")
    return env


def _dbt_env() -> dict[str, str]:
    # Forward Postgres creds into the task env; the profiles.yml written at
    # runtime reads them via shell expansion.
    keys = ("POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB")
    return {k: os.environ[k] for k in keys if k in os.environ}


def _dbt_bash(cmd: str) -> str:
    # Write a clean profiles.yml at runtime from the task env, then run dbt
    # against it. Unquoted heredoc => the shell substitutes the real cred
    # values, so there is no host file, no encoding risk, no path guessing.
    return (
        "set -e\n"
        f"mkdir -p {DBT_PROFILES_DIR}\n"
        f"cat > {DBT_PROFILES_DIR}/profiles.yml <<PROFILESEOF\n"
        "pulse:\n"
        "  target: prod\n"
        "  outputs:\n"
        "    prod:\n"
        "      type: postgres\n"
        '      host: "${POSTGRES_HOST:-warehouse}"\n'
        "      port: ${POSTGRES_PORT:-5432}\n"
        '      user: "$POSTGRES_USER"\n'
        '      password: "$POSTGRES_PASSWORD"\n'
        '      dbname: "${POSTGRES_DB:-pulse}"\n'
        "      schema: marts\n"
        "      threads: 4\n"
        "PROFILESEOF\n"
        f"cd {DBT_DIR} && dbt {cmd} --profiles-dir {DBT_PROFILES_DIR}\n"
    )


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["pulse"],
)
def pulse_pipeline():
    @task
    def extract(source: str, ds: str | None = None) -> str:
        from pulse.extractors.adzuna import AdzunaExtractor
        from pulse.extractors.remoteok import RemoteOKExtractor
        from pulse.extractors.usajobs import USAJobsExtractor

        extractors = {
            "remoteok": RemoteOKExtractor,
            "adzuna": AdzunaExtractor,
            "usajobs": USAJobsExtractor,
        }
        return extractors[source]().run(date.fromisoformat(ds))

    @task
    def load_raw(ds: str | None = None) -> None:
        import io

        import boto3
        import pandas as pd
        import psycopg2

        from pulse.warehouse import load_raw_partition

        bucket = os.environ["S3_BUCKET"]
        s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-2"))

        def _read_silver(prefix: str) -> pd.DataFrame:
            # Sources partition inconsistently (RemoteOK writes
            # silver/<prefix>/ingestion_date=D/, Adzuna/USAJobs write
            # silver/<prefix>/source=X/ingestion_date=D/), so list the whole
            # prefix and filter on the date segment rather than anchoring on
            # a single directory shape.
            date_segment = f"ingestion_date={ds}/"
            paginator = s3.get_paginator("list_objects_v2")
            keys = [
                o["Key"]
                for page in paginator.paginate(Bucket=bucket, Prefix=f"silver/{prefix}/")
                for o in page.get("Contents", [])
                if date_segment in o["Key"] and o["Key"].endswith(".parquet")
            ]
            frames = [
                pd.read_parquet(io.BytesIO(s3.get_object(Bucket=bucket, Key=k)["Body"].read()))
                for k in keys
            ]
            df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
            return df

        jobs_df = _read_silver("jobs")
        skills_df = _read_silver("job_skills")

        conn = psycopg2.connect(
            host=os.environ.get("POSTGRES_HOST", "localhost"),
            port=os.environ.get("POSTGRES_PORT", "5432"),
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
            dbname=os.environ.get("POSTGRES_DB", "pulse"),
        )
        try:
            load_raw_partition(conn, ds, jobs_df, skills_df)
        finally:
            conn.close()

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=_dbt_bash("run"),
        env=_dbt_env(),
        append_env=True,
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=_dbt_bash("test"),
        env=_dbt_env(),
        append_env=True,
    )

    load = load_raw()
    for source in SOURCES:
        extracted = extract.override(task_id=f"extract_{source}")(source)
        silver = DockerOperator(
            task_id=f"silver_{source}",
            image=SPARK_IMAGE,
            command=f"spark/silver_{source}.py --date {{{{ ds }}}}",
            environment=_spark_env(),
            docker_url="unix://var/run/docker.sock",
            network_mode="bridge",
            auto_remove="success",
            mount_tmp_dir=False,
        )
        extracted >> silver >> load

    load >> dbt_run >> dbt_test


pulse_pipeline()
