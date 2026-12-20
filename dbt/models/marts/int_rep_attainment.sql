{{ config(materialized='table') }}

with monthly_sales as (
    select
        rep_id,
        cast(date_trunc('month', cast(transaction_date as date)) as date) as sales_month,
        sum(net_sales_amount) as actual_sales_amount
    from {{ ref('fact_sales') }}
    group by
        rep_id,
        cast(date_trunc('month', cast(transaction_date as date)) as date)
),
normalized_targets as (
    select
        rep_id,
        case
            when regexp_like(cast(target_month as varchar), '^\d{4}-\d{2}$')
                then cast(date_parse(cast(target_month as varchar) || '-01', '%Y-%m-%d') as date)
            when regexp_like(cast(target_month as varchar), '^\d{4}-\d{2}-\d{2}')
                then cast(date_parse(substr(cast(target_month as varchar), 1, 10), '%Y-%m-%d') as date)
            else try(cast(target_month as date))
        end as sales_month,
        coalesce(cast(target_revenue as double), 0.0) as target_revenue
    from {{ ref('stg_targets') }}
),
monthly_targets as (
    select
        rep_id,
        sales_month,
        sum(target_revenue) as target_amount
    from normalized_targets
    where sales_month is not null
    group by
        rep_id,
        sales_month
)
select
    coalesce(s.rep_id, t.rep_id) as rep_id,
    coalesce(s.sales_month, t.sales_month) as sales_month,
    coalesce(s.actual_sales_amount, 0.0) as actual_sales_amount,
    coalesce(t.target_amount, 0.0) as target_amount,
    case
        when coalesce(t.target_amount, 0.0) > 0
            then coalesce(s.actual_sales_amount, 0.0) / t.target_amount
        else 0.0
    end as attainment_ratio
from monthly_sales as s
full outer join monthly_targets as t
    on s.rep_id = t.rep_id
   and s.sales_month = t.sales_month