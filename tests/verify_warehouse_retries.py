"""Run the Adzuna retry fixture through Spark, the Airflow loader, and dbt."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections import Counter
from contextlib import closing
from dataclasses import replace
from datetime import date
from hashlib import md5
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

import pandas as pd
import psycopg2
from psycopg2 import sql

from pulse import bronze
from pulse.warehouse import load_raw_partition

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "fixtures" / "warehouse_retries"
SOURCE = "Adzuna"
FIRST_DAY = date(2025, 5, 1)
SECOND_DAY = date(2025, 5, 2)
BATCHES = (
    (FIRST_DAY, "initial.json"),
    (FIRST_DAY, "correction.json"),
    (SECOND_DAY, "late.json"),
)
FIELDS = ("title", "salary_min_usd", "salary_max_usd", "salary_avg_usd")


def connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5433"),
        user=os.getenv("POSTGRES_USER", "pulse"),
        password=os.getenv("POSTGRES_PASSWORD", "pulse"),
        dbname=os.getenv("POSTGRES_DB", "pulse"),
    )


def create_raw(prefix):
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        schema = sql.Identifier(prefix + "raw")
        cur.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        for name in ("raw_jobs", "raw_job_skills"):
            cur.execute(
                sql.SQL("CREATE TABLE {}.{} (LIKE raw.{} INCLUDING ALL)").format(
                    schema, sql.Identifier(name), sql.Identifier(name)
                )
            )


def drop_schemas(prefix):
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        for name in ("marts", "staging", "raw"):
            cur.execute(
                sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(prefix + name))
            )


def transform(lake, run_date, image):
    if image:
        command = [
            "docker",
            "run",
            "--rm",
            "-e",
            "DATA_LAKE_BACKEND=local",
            "-e",
            "DATA_LAKE_ROOT=/lake",
        ]
        for path, destination, readonly in (
            (ROOT / "pulse", "/app/pulse", ",readonly"),
            (ROOT / "spark", "/app/spark", ",readonly"),
            (lake, "/lake", ""),
        ):
            command += ["--mount", f"type=bind,source={path},target={destination}{readonly}"]
        command.append(image)
        env = None
    else:
        command = ["spark-submit"]
        env = dict(
            os.environ, DATA_LAKE_BACKEND="local", DATA_LAKE_ROOT=str(lake), PYTHONPATH=str(ROOT)
        )
    command += [
        "--master",
        "local[2]",
        "--conf",
        "spark.ui.enabled=false",
        "--conf",
        "spark.sql.shuffle.partitions=2",
        "spark/silver_adzuna.py",
        "--date",
        run_date.isoformat(),
    ]
    subprocess.run(command, check=True, cwd=ROOT, env=env)


def load(lake, prefix, run_date):
    jobs, skills = (
        pd.read_parquet(lake / f"silver/{table}/source={SOURCE}/ingestion_date={run_date}")
        for table in ("jobs", "job_skills")
    )
    with closing(connect()) as conn:
        load_raw_partition(conn, run_date, jobs, skills, schema=prefix + "raw")


def build_models(prefix, workdir):
    subprocess.run(
        [
            sys.executable,
            "-c",
            "from dbt.cli.main import cli; cli()",
            "build",
            "--project-dir",
            str(ROOT / "dbt"),
            "--profiles-dir",
            str(ROOT / "dbt"),
            "--target",
            "dev",
            "--target-path",
            str(workdir / "dbt_target"),
            "--log-path",
            str(workdir / "dbt_logs"),
            "--vars",
            json.dumps({"schema_prefix": prefix}),
        ],
        check=True,
        cwd=ROOT,
    )


def check_restart_boundary(prefix):
    with closing(connect()) as conn, conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT count(*) FROM {}.raw_jobs").format(sql.Identifier(prefix + "raw"))
        )
        if cur.fetchone()[0] == 0:
            raise AssertionError("Raw load must be committed before the interruption")
        cur.execute("SELECT to_regclass(%s)", (prefix + "marts.fact_job_posting",))
        if cur.fetchone()[0] is not None:
            raise AssertionError("The interruption must happen before modeling")


def assess(prefix, expected, input_rows, missing_ids, recovery_seconds=None):
    with closing(connect()) as conn, conn.cursor() as cur:
        marts = sql.Identifier(prefix + "marts")
        cur.execute(
            sql.SQL("""
            select f.posting_id, f.job_posting_key, r.role_title,
                   f.salary_min_usd, f.salary_max_usd, f.salary_avg_usd
            from {marts}.fact_job_posting as f
            left join {marts}.dim_role as r on f.role_key = r.role_key
        """).format(marts=marts)
        )
        postings = cur.fetchall()
        cur.execute(sql.SQL("SELECT posting_id, skill FROM {}.fact_job_skill").format(marts))
        pairs = cur.fetchall()

    rows_by_id = {}
    for row in postings:
        rows_by_id.setdefault(row[0], []).append(row[1:])
    expected_ids = {row["posting_id"] for row in expected["postings"]}
    expected_pairs = {tuple(pair) for pair in expected["posting_skills"]}
    wrong_values = []
    correct_ids = set()
    for row in expected["postings"]:
        key = row["posting_id"]
        actual_rows = rows_by_id.get(key, [])
        expected_values = [md5(key.encode()).hexdigest(), *(row[field] for field in FIELDS)]
        for actual in actual_rows:
            wrong_values.extend(
                (key, field, str(want), str(got))
                for field, want, got in zip(("job_posting_key", *FIELDS), expected_values, actual)
                if want != got
            )
        if actual_rows == [tuple(expected_values)]:
            correct_ids.add(key)

    duplicate_keys = sum(count - 1 for count in Counter(row[0] for row in postings).values())
    duplicate_skills = sum(count - 1 for count in Counter(pairs).values())
    missing_keys = sorted(expected_ids - rows_by_id.keys())
    unexpected_keys = sorted(rows_by_id.keys() - expected_ids, key=str)
    missing_pairs = sorted(expected_pairs - set(pairs))
    unexpected_pairs = sorted(set(pairs) - expected_pairs, key=str)
    corrections = set(expected["corrected_posting_ids"])
    report = {
        "input_rows": input_rows,
        "rejected_input_rows_missing_id": missing_ids,
        "distinct_postings": len(rows_by_id),
        "expected_corrections_applied": len(corrections & correct_ids),
        "posting_skill_pairs": len(set(pairs)),
        "duplicate_posting_keys": duplicate_keys,
        "duplicate_posting_skill_pairs": duplicate_skills,
        "missing_posting_keys": len(missing_keys),
        "unexpected_posting_keys": len(unexpected_keys),
        "missing_posting_skill_pairs": len(missing_pairs),
        "unexpected_posting_skill_pairs": len(unexpected_pairs),
        "wrong_field_values": len(wrong_values),
        "wrong_salary_values": sum(field.startswith("salary_") for _, field, _, _ in wrong_values),
        "recovery_seconds": round(perf_counter() - recovery_seconds, 3)
        if recovery_seconds is not None
        else None,
    }
    if any(
        (
            duplicate_keys,
            duplicate_skills,
            missing_keys,
            unexpected_keys,
            missing_pairs,
            unexpected_pairs,
            wrong_values,
            corrections - correct_ids,
        )
    ):
        raise AssertionError(
            {
                "metrics": report,
                "missing_postings": missing_keys,
                "unexpected_postings": unexpected_keys,
                "missing_pairs": missing_pairs,
                "unexpected_pairs": unexpected_pairs,
                "wrong_values": wrong_values,
            }
        )
    return report


def verify(lake, image):
    expected = json.loads((FIXTURE / "expected.json").read_bytes())
    bronze.settings = replace(bronze.settings, data_lake_root=str(lake), data_lake_backend="local")
    input_rows = missing_ids = 0
    for run_date, name in BATCHES:
        payload = (FIXTURE / name).read_bytes()
        bronze.write_bronze(payload, SOURCE, run_date)
        rows = json.loads(payload)
        input_rows += len(rows)
        missing_ids += sum(not row.get("id") for row in rows)
    if missing_ids != expected["rejected_input_rows_missing_id"]:
        raise AssertionError("Missing ID count in the fixture changed")

    token = uuid4().hex[:12]
    clean = f"retry_{token}_clean_"
    restart = f"retry_{token}_restart_"
    report = {}
    try:
        create_raw(clean)
        for run_date in (FIRST_DAY, SECOND_DAY):
            transform(lake, run_date, image)
            load(lake, clean, run_date)
        build_models(clean, lake)
        report["clean_load"] = assess(clean, expected, input_rows, missing_ids)

        # Replay the original pre-correction batch, which must keep its old rank.
        before = bronze.bronze_batches(SOURCE, FIRST_DAY)
        original = (FIXTURE / "initial.json").read_bytes()
        bronze.write_bronze(original, SOURCE, FIRST_DAY)
        if bronze.bronze_batches(SOURCE, FIRST_DAY) != before:
            raise AssertionError("Identical batch replay changed the bronze manifest")
        transform(lake, FIRST_DAY, image)
        load(lake, clean, FIRST_DAY)
        build_models(clean, lake)
        report["identical_replay"] = assess(
            clean, expected, input_rows + len(json.loads(original)), missing_ids + 1
        )

        create_raw(restart)
        load(lake, restart, FIRST_DAY)
        load(lake, restart, SECOND_DAY)
        check_restart_boundary(restart)
        recovery_start = perf_counter()
        # Resume on fresh connections, repeating the last committed load task.
        load(lake, restart, SECOND_DAY)
        build_models(restart, lake)
        report["restart_after_load"] = assess(
            restart, expected, input_rows, missing_ids, recovery_start
        )
    finally:
        drop_schemas(restart)
        drop_schemas(clean)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--spark-image", help="Run Spark with this local Docker image instead of spark-submit"
    )
    parser.add_argument("--report", type=Path, help="Write the scenario metrics to this JSON file")
    args = parser.parse_args()
    scratch = ROOT / "data"
    scratch.mkdir(exist_ok=True)
    with TemporaryDirectory(prefix="warehouse_retry_", dir=scratch) as workspace:
        report = verify(Path(workspace), args.spark_image)
    result = json.dumps(report, indent=2)
    print(result)
    if args.report:
        args.report.write_text(result + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
