-- ============================================================
-- 03_populate_dim_date.sql
-- Fills dim_date with every day from 2020-01-01 to 2030-12-31.
--
-- dim_date is STATIC reference data (the calendar never changes).
-- In practice dbt's dim_date model (dbt/models/marts/dim_date.sql)
-- (re)builds this table on every `dbt run`, so this script is a
-- manual fallback / reference only, not auto-executed by the
-- "warehouse" container.
--
-- Re-runnable: the TRUNCATE clears the table first, so running
-- this twice will not create duplicate days.
-- ============================================================

SET search_path TO marts;

TRUNCATE TABLE marts.dim_date;

INSERT INTO marts.dim_date
SELECT
    CAST(TO_CHAR(d, 'YYYYMMDD') AS INTEGER)      AS date_key,
    d                                             AS full_date,
    EXTRACT(YEAR FROM d)::INTEGER                 AS year,
    EXTRACT(QUARTER FROM d)::INTEGER              AS quarter,
    EXTRACT(MONTH FROM d)::INTEGER                AS month,
    TRIM(TO_CHAR(d, 'Mon'))                       AS month_name,
    EXTRACT(WEEK FROM d)::INTEGER                 AS week_of_year,   -- ISO week
    EXTRACT(DOW FROM d)::INTEGER                  AS day_of_week,    -- 0=Sun .. 6=Sat
    TRIM(TO_CHAR(d, 'Dy'))                        AS day_name,
    EXTRACT(DOW FROM d) IN (0, 6)                 AS is_weekend
FROM generate_series(DATE '2020-01-01', DATE '2030-12-31', INTERVAL '1 day') AS d;

-- Quick sanity check (expect 4018 rows, min 2020-01-01, max 2030-12-31):
-- SELECT COUNT(*), MIN(full_date), MAX(full_date) FROM marts.dim_date;
