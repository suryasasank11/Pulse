![CI](https://github.com/suryasasank11/pulse/actions/workflows/ci.yml/badge.svg)
# Pulse — Track Trends. Discover Opportunities.

**Pulse** is a production-grade, end-to-end data platform that ingests job postings from
multiple live sources, cleans and conforms them with Spark, models them into a dimensional
warehouse with dbt, and serves analytics over the AI / ML / Data job market — all
orchestrated as a single scheduled Airflow pipeline.

It is built as a faithful, scaled-down version of how a real data team would stand up a
medallion lakehouse: immutable raw capture, a distributed transform layer, a star-schema
warehouse, and automated tests.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A1[RemoteOK API]
        A2[Adzuna API]
        A3[USAJobs API]
    end

    subgraph Lake["AWS S3 Data Lake"]
        B[Bronze<br/>raw JSON]
        S[Silver<br/>clean Parquet]
    end

    subgraph Warehouse["Postgres (local Docker)"]
        R[RAW<br/>landed tables]
        STG[STAGING<br/>dbt views]
        M[MARTS<br/>star schema]
    end


    A1 & A2 & A3 -->|Python extractors| B
    B -->|PySpark| S
    S -->|load_raw: pandas bulk insert| R
    R -->|dbt| STG --> M
```

Every stage is a task in one Airflow DAG (`pulse_pipeline`), so the whole flow runs daily
on a single logical date with no manual intervention.

---

## Tech stack

| Layer            | Technology                                   |
|------------------|----------------------------------------------|
| Ingestion        | Python (requests, retry/backoff)             |
| Data lake        | AWS S3 (medallion: bronze / silver)          |
| Transform        | Apache Spark 3.5 (PySpark), Dockerized       |
| Warehouse        | Postgres 16 (local Docker)                   |
| Modeling / tests | dbt (star schema, schema & relationship tests)|
| Orchestration    | Apache Airflow 3 (Astro Runtime)             |
| Packaging        | Docker / Docker Compose                      |

---

## Data sources

Three independent public job APIs, each behind its own extractor:

- **RemoteOK** — remote tech roles
- **Adzuna** — broad US job market (paginated search)
- **USAJobs** — US federal IT postings (category 2210)

Adding a fourth source is intentionally cheap: write one extractor and one silver mapping.
No warehouse or dbt changes are required (see *Design decisions*).

---

## Pipeline stages (medallion)

1. **Bronze** — Each extractor pulls a source and lands the raw JSON, untouched, to
   `s3://<bucket>/bronze/source=<X>/ingestion_date=<ds>/`. Raw capture is immutable and
   replayable.
2. **Silver** — A PySpark job per source reads its bronze batches, conforms them to a single
   unified schema (`posting_id, source, title, company, location, salary_*, is_remote,
   job_url, posted_at, ingestion_date, source_updated_at, ingested_at, version_id`),
   selects the winning posting and its skills, and writes partitioned Parquet to `silver/`.
3. **RAW (Postgres)** — The Airflow `load_raw` task reads all silver Parquet for the run
   date from S3 and bulk-inserts it into `pulse.raw` (delete-then-insert per
   `ingestion_date`, so re-runs are idempotent).
4. **STAGING (dbt)** — Views that type, clean, and de-duplicate the raw tables.
5. **MARTS (dbt)** — A Kimball-style star schema, materialized as tables.

See [warehouse retry verification](docs/WAREHOUSE_RETRIES.md) for posting precedence,
the database upgrade, and measured recovery results.

---

## Data model

A conformed star schema in `pulse.marts`:

**Dimensions** — `dim_source`, `dim_company`, `dim_location`, `dim_skill`, `dim_role`,
`dim_date`
**Facts** — `fact_job_posting` (grain: one posting) and `fact_job_skill` (bridge:
posting × skill)

Surrogate keys use Postgres `md5()` hashes, and the marts ship with dbt
`unique` / `not_null` / `relationships` tests so referential integrity is enforced on
every run.

---

## Orchestration

The `pulse_pipeline` DAG (`@daily`, `catchup=False`, retries on failure) wires the stages
together:

```
extract_remoteok ┐
extract_adzuna   ├─→ silver_<src> (pulse-spark container) ─┐
extract_usajobs  ┘                                          ├─→ load_raw ─→ dbt_run ─→ dbt_test
```

- **extract_** tasks run the Python extractors in-process.
- **silver_** tasks launch the `pulse-spark` image as sibling containers via the mounted
  Docker socket, reusing the exact Spark/Java environment.
- **load_raw** reads the run date's silver Parquet from S3 and bulk-loads it into Postgres.
- **dbt_run / dbt_test** build and validate the warehouse models.

A single `{{ ds }}` is threaded through extract and silver, so the run date is one source of
truth — eliminating the date-drift bugs that plague manually parameterized runs.

---

## Running it locally

**Prerequisites:** Docker Desktop, the [Astro CLI](https://docs.astronomer.io/astro/cli/overview),
Python 3.12, and accounts/keys for AWS (S3), Adzuna, and USAJobs.

```bash
# 1. Configure secrets
cp .env.example .env        # then fill in your AWS / Postgres / API keys

# 2. Build the Spark image used by the silver tasks
docker build -t pulse-spark -f spark/Dockerfile .

# 3. Start Airflow (Astro) — merges docker-compose.override.yml, which brings
#    up the Postgres "warehouse" container too (schemas + raw tables created
#    on first boot from sql/00_setup.sql). scheduler/triggerer/api-server
#    reach it at host "warehouse" on port 5432; from your own machine it's
#    localhost:5433 (Astro's own metadata Postgres already claims host 5432).
astro dev start

# 4. Run the whole pipeline for a date
astro dev run dags test pulse_pipeline 2026-06-15
```

Open the Airflow UI at `localhost:8080` and unpause `pulse_pipeline` to run it on schedule.

To run dbt directly from your host (outside Docker) against the same warehouse,
export the `POSTGRES_*` vars from `.env` first — the container-network hostname `warehouse`
only resolves inside Docker; from the host, use `POSTGRES_HOST=localhost`.

---

## Project structure

```
.
├── pulse/                 # ingestion package (extractors, bronze writer, config)
│   └── extractors/        # remoteok, adzuna, usajobs (+ shared base)
├── spark/                 # PySpark silver jobs + Spark Dockerfile
├── sql/                   # Postgres schema DDL (00_setup.sql auto-runs on container init)
├── dbt/                   # dbt project (staging views, marts star schema, tests)
├── dags/                  # Airflow DAGs (pulse_pipeline, ingest_remoteok)
├── requirements.txt       # Airflow image deps (docker, psycopg2, pandas, dbt-postgres)
├── Dockerfile             # Astro runtime image
├── docker-compose.override.yml   # mounts the Docker socket for silver tasks
└── .env.example           # required environment variables
```

---

## Design decisions

A few choices that make the project robust rather than just functional:

- **Source-agnostic silver schema.** Every source maps to one unified shape, so the
  warehouse and dbt layer never need to know how many sources exist. New source = one
  extractor + one mapping.
- **Medallion separation.** Raw bronze is immutable and replayable; silver is the only
  place cleaning logic lives; marts are pure modeling. Failures are isolated to a layer.
- **Native `md5()` surrogate keys.** Removes the `dbt_utils` dependency and keeps key
  generation inside the warehouse.
- **Spark pinned to Java 17.** Spark 3.5 doesn't support Java 21; the Spark image pins
  `python:3.11-slim-bookworm` to get a compatible JVM — a real interop gotcha, solved once.
- **Local Postgres warehouse.** No cloud warehouse trial/billing to manage; the whole
  warehouse layer runs in one Docker container defined in `docker-compose.override.yml`.
- **Idempotent, date-driven runs.** `load_raw` deletes and reloads each `ingestion_date`
  partition, and a single threaded run date make re-runs safe.
- **Reproducible config, no secrets in git.** The checked-in dbt profile reads credentials
  from environment variables. See `.env.example` for the settings.

---

## Possible extensions

- Managed Postgres (RDS/Aurora) in place of the local Docker container for a real
  deployment.
- A natural-language → SQL assistant over the marts.

---

## Author

**Jaya Surya Sasank** — MS Computer Science, Virginia Commonwealth University
GitHub: [@suryasasank11](https://github.com/suryasasank11)
