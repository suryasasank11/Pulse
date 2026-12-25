-- ============================================================
-- 00_setup.sql
-- Creates the medallion schemas and the RAW landing tables for
-- the AI Job Market Analytics Platform, running on local Postgres.
--
-- Mounted into /docker-entrypoint-initdb.d, so Postgres runs this
-- automatically the first time the "warehouse" container starts
-- with an empty data volume. Every statement uses IF NOT EXISTS,
-- so it is also safe to re-run by hand.
-- ============================================================

-- The medallion layers, as schemas. STAGING and MARTS are owned by
-- dbt (views / tables respectively); RAW is loaded directly by the
-- Airflow load_raw task, so its tables are declared here.
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

COMMENT ON SCHEMA raw IS 'Bronze: raw landed data, as ingested';
COMMENT ON SCHEMA staging IS 'Silver: cleaned and conformed';
COMMENT ON SCHEMA marts IS 'Gold: star schema for analytics';

-- ---------- raw.raw_jobs ----------
-- Landed from S3 silver Parquet by the load_raw task (bulk insert,
-- truncate-and-load per ingestion_date).
CREATE TABLE IF NOT EXISTS raw.raw_jobs (
    posting_id      TEXT,
    source          TEXT,
    title           TEXT,
    company         TEXT,
    location_raw    TEXT,
    salary_min_usd  NUMERIC(12,2),
    salary_max_usd  NUMERIC(12,2),
    salary_avg_usd  NUMERIC(12,2),
    is_remote       BOOLEAN,
    job_url         TEXT,
    posted_at       TIMESTAMP,
    ingestion_date  DATE
);

ALTER TABLE raw.raw_jobs
    ADD COLUMN IF NOT EXISTS source_updated_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS ingested_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS version_id TEXT;

CREATE INDEX IF NOT EXISTS ix_raw_jobs_ingestion_date ON raw.raw_jobs (ingestion_date);

-- ---------- raw.raw_job_skills ----------
CREATE TABLE IF NOT EXISTS raw.raw_job_skills (
    posting_id      TEXT,
    skill           TEXT,
    ingestion_date  DATE
);

ALTER TABLE raw.raw_job_skills ADD COLUMN IF NOT EXISTS version_id TEXT;

CREATE INDEX IF NOT EXISTS ix_raw_job_skills_ingestion_date ON raw.raw_job_skills (ingestion_date);
