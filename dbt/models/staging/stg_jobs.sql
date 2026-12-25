with ranked as (
    select
        posting_id,
        source,
        trim(title) as title,
        trim(company) as company,
        trim(location_raw) as location_raw,
        salary_min_usd,
        salary_max_usd,
        salary_avg_usd,
        is_remote,
        job_url,
        posted_at,
        ingestion_date,
        source_updated_at,
        ingested_at,
        version_id,
        row_number() over (
            partition by posting_id
            order by
                -- Keep this ordering aligned with pulse/silver.py.
                coalesce(
                    source_updated_at,
                    ingested_at,
                    ingestion_date::timestamp at time zone 'UTC'
                ) desc nulls last,
                ingested_at desc nulls last,
                ingestion_date desc nulls last,
                version_id collate "C" desc nulls last,
                -- Stable fallback for rows loaded before version IDs existed.
                jsonb_build_array(
                    source, title, company, location_raw, salary_min_usd, salary_max_usd,
                    salary_avg_usd, is_remote, job_url, posted_at
                )::text collate "C" desc
        ) as version_rank
    from {{ source('pulse_raw', 'raw_jobs') }}
    where nullif(trim(posting_id), '') is not null
)

select
    posting_id,
    source,
    title,
    company,
    location_raw,
    salary_min_usd,
    salary_max_usd,
    salary_avg_usd,
    is_remote,
    job_url,
    posted_at,
    ingestion_date,
    source_updated_at,
    ingested_at,
    version_id
from ranked
where version_rank = 1
