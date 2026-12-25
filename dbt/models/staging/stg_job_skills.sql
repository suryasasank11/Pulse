select distinct
    skills.posting_id,
    lower(trim(skills.skill)) as skill
from {{ source('pulse_raw', 'raw_job_skills') }} as skills
inner join {{ ref('stg_jobs') }} as jobs
    on skills.posting_id = jobs.posting_id
    and skills.ingestion_date is not distinct from jobs.ingestion_date
    and skills.version_id is not distinct from jobs.version_id
where nullif(trim(skills.skill), '') is not null
