-- ============================================================
-- 02_facts.sql
-- The two fact tables of the star schema (gold / marts), as a
-- manual reference / initial scaffold. dbt owns and rebuilds
-- these tables on every `dbt run`; this script is not
-- auto-executed by the "warehouse" container.
-- Run AFTER 01_dimensions.sql: the foreign keys reference the
-- dimension tables, and fact_job_skill references fact_job_posting.
-- ============================================================

SET search_path TO marts;

-- ---------- fact_job_posting ----------
-- GRAIN: one row per (deduplicated) job posting.
--   posting_id  -> the source's own id, kept as a "degenerate
--                  dimension" (an attribute we filter by but that
--                  needs no table of its own).
--   *_key       -> foreign keys into the dimensions.
--   *_usd       -> measures: salary normalized to annual USD.
CREATE TABLE IF NOT EXISTS marts.fact_job_posting (
    job_posting_key  VARCHAR(32)  NOT NULL,   -- hashed surrogate
    posting_id       TEXT         NOT NULL,   -- source natural id (degenerate dimension)

    company_key      VARCHAR(32),
    location_key     VARCHAR(32),
    date_key         INTEGER,
    role_key         VARCHAR(32),
    source_key       VARCHAR(32),

    salary_min_usd   NUMERIC(12,2),
    salary_max_usd   NUMERIC(12,2),
    salary_avg_usd   NUMERIC(12,2),
    is_remote        BOOLEAN,

    job_url          TEXT,
    loaded_at        TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT pk_fact_job_posting PRIMARY KEY (job_posting_key),
    CONSTRAINT fk_fjp_company  FOREIGN KEY (company_key)  REFERENCES marts.dim_company  (company_key),
    CONSTRAINT fk_fjp_location FOREIGN KEY (location_key) REFERENCES marts.dim_location (location_key),
    CONSTRAINT fk_fjp_date     FOREIGN KEY (date_key)     REFERENCES marts.dim_date     (date_key),
    CONSTRAINT fk_fjp_role     FOREIGN KEY (role_key)     REFERENCES marts.dim_role     (role_key),
    CONSTRAINT fk_fjp_source   FOREIGN KEY (source_key)   REFERENCES marts.dim_source   (source_key)
);
COMMENT ON TABLE marts.fact_job_posting IS 'Gold fact: one row per job posting';

-- Indexing / partitioning: NOT needed at our scale. Postgres' planner
-- prunes well on its own for tables up to tens of millions of rows.
-- If this table ever grew much larger, the most common filter is the
-- posting date, so you would add:
--     CREATE INDEX ix_fact_job_posting_date_key ON marts.fact_job_posting (date_key);

-- ---------- fact_job_skill (bridge) ----------
-- GRAIN: one row per (job posting, skill) pair.
-- This is how we model the many-to-many between postings and skills.
-- It has NO surrogate key of its own; its primary key is the
-- COMBINATION of the two foreign keys.
CREATE TABLE IF NOT EXISTS marts.fact_job_skill (
    job_posting_key  VARCHAR(32)  NOT NULL,
    skill_key        VARCHAR(32)  NOT NULL,

    CONSTRAINT pk_fact_job_skill PRIMARY KEY (job_posting_key, skill_key),
    CONSTRAINT fk_fjs_posting FOREIGN KEY (job_posting_key) REFERENCES marts.fact_job_posting (job_posting_key),
    CONSTRAINT fk_fjs_skill   FOREIGN KEY (skill_key)       REFERENCES marts.dim_skill        (skill_key)
);
COMMENT ON TABLE marts.fact_job_skill IS 'Bridge: links postings to their required skills';
