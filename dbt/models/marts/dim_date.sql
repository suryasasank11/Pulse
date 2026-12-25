-- Calendar dimension: one row per day, 2020-01-01 through 2030-12-31.
-- date_key is a smart integer (YYYYMMDD) that the facts join on directly.
with dates as (
    select generate_series('2020-01-01'::date, '2030-12-31'::date, interval '1 day')::date as full_date
)
select
    cast(to_char(full_date, 'YYYYMMDD') as integer) as date_key,
    full_date,
    extract(year from full_date)::integer           as year,
    extract(quarter from full_date)::integer         as quarter,
    extract(month from full_date)::integer           as month,
    trim(to_char(full_date, 'Mon'))                  as month_name,
    extract(week from full_date)::integer            as week_of_year,
    extract(dow from full_date)::integer             as day_of_week,
    trim(to_char(full_date, 'Dy'))                   as day_name,
    case when extract(dow from full_date) in (0, 6) then true else false end as is_weekend
from dates
