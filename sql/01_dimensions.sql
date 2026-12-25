-- ============================================================
-- 01_dimensions.sql
-- The six dimension tables of the star schema (gold / marts), as
-- a manual reference / initial scaffold. dbt owns and rebuilds
-- these tables on every `dbt run` (materialized: table); this
-- script is not auto-executed by the "warehouse" container.
--
-- NOTE on keys: every dimension has a surrogate primary key.
--   * dim_date uses a "smart" integer key in YYYYMMDD form.
--   * Every other dim uses a 32-char hex md5() of its natural key,
--     generated downstream by dbt. The DDL just declares the
--     column; it does not generate the value.
-- ============================================================

SET search_path TO marts;

-- ---------- dim_date ----------
-- Static calendar reference data. date_key is YYYYMMDD
-- (e.g. 20260531): human-readable, naturally sortable, and
-- stable forever, so it is the one key we do not hash.
CREATE TABLE IF NOT EXISTS marts.dim_date (
    date_key      INTEGER      NOT NULL,   -- YYYYMMDD
    full_date     DATE         NOT NULL,
    year          INTEGER      NOT NULL,
    quarter       INTEGER      NOT NULL,   -- 1..4
    month         INTEGER      NOT NULL,   -- 1..12
    month_name    VARCHAR(9)   NOT NULL,   -- short name, e.g. 'May'
    week_of_year  INTEGER      NOT NULL,   -- ISO week 1..53
    day_of_week   INTEGER      NOT NULL,   -- 0=Sun .. 6=Sat
    day_name      VARCHAR(9)   NOT NULL,   -- short name, e.g. 'Sat'
    is_weekend    BOOLEAN      NOT NULL,
    CONSTRAINT pk_dim_date PRIMARY KEY (date_key)
);
COMMENT ON TABLE marts.dim_date IS 'Calendar dimension';

-- ---------- dim_company ----------
CREATE TABLE IF NOT EXISTS marts.dim_company (
    company_key   VARCHAR(32)  NOT NULL,   -- hashed surrogate (set by dbt)
    company_name  TEXT         NOT NULL,   -- natural key
    industry      TEXT,
    company_size  TEXT,                    -- e.g. '1-50', '51-200'
    is_startup    BOOLEAN,
    CONSTRAINT pk_dim_company PRIMARY KEY (company_key)
);
COMMENT ON TABLE marts.dim_company IS 'Hiring companies';

-- ---------- dim_location ----------
CREATE TABLE IF NOT EXISTS marts.dim_location (
    location_key  VARCHAR(32)  NOT NULL,
    city          TEXT,
    state         TEXT,                    -- 2-letter US state where known
    country       TEXT,
    region        TEXT,                    -- e.g. 'West', 'Northeast'
    is_remote     BOOLEAN      NOT NULL,
    CONSTRAINT pk_dim_location PRIMARY KEY (location_key)
);
COMMENT ON TABLE marts.dim_location IS 'Normalized job locations';

-- ---------- dim_role ----------
CREATE TABLE IF NOT EXISTS marts.dim_role (
    role_key         VARCHAR(32)  NOT NULL,
    role_family      TEXT         NOT NULL,  -- 'ML Engineer', 'Data Engineer', ...
    seniority_level  TEXT,                   -- 'intern','entry','mid','senior','staff','principal'
    employment_type  TEXT,                   -- 'full_time','part_time','contract','internship'
    CONSTRAINT pk_dim_role PRIMARY KEY (role_key)
);
COMMENT ON TABLE marts.dim_role IS 'Standardized role family, seniority, employment type';

-- ---------- dim_source ----------
CREATE TABLE IF NOT EXISTS marts.dim_source (
    source_key   VARCHAR(32)  NOT NULL,
    source_name  TEXT         NOT NULL,    -- 'RemoteOK','Adzuna','USAJobs','HackerNews'
    source_type  TEXT,                     -- 'api','aggregator','government','community'
    CONSTRAINT pk_dim_source PRIMARY KEY (source_key)
);
COMMENT ON TABLE marts.dim_source IS 'Origin job board / API';

-- ---------- dim_skill ----------
CREATE TABLE IF NOT EXISTS marts.dim_skill (
    skill_key       VARCHAR(32)  NOT NULL,
    skill_name      TEXT         NOT NULL,  -- 'Python','PyTorch','Spark', ...
    skill_category  TEXT,                   -- 'language','framework','cloud','tool','database'
    CONSTRAINT pk_dim_skill PRIMARY KEY (skill_key)
);
COMMENT ON TABLE marts.dim_skill IS 'Catalog of skills mentioned in postings';
