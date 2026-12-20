{{ config(materialized='table') }}

with bounds as (
    select
        coalesce(cast(min(transaction_date) as date), date '2025-01-01') as min_dt,
        coalesce(cast(max(transaction_date) as date), date '2026-12-31') as max_dt
    from {{ ref('stg_transactions') }}
),
dates as (
    select cast(d as date) as calendar_date
    from bounds
    cross join unnest(sequence(min_dt, max_dt, interval '1' day)) as t(d)
)
select
    cast(date_format(calendar_date, '%Y%m%d') as integer) as date_key,
    calendar_date,
    year(calendar_date) as calendar_year,
    quarter(calendar_date) as calendar_quarter,
    month(calendar_date) as calendar_month,
    date_format(calendar_date, '%M') as month_name,
    cast(date_trunc('month', calendar_date) as date) as month_start_date,
    day_of_week(calendar_date) as day_of_week
from dates