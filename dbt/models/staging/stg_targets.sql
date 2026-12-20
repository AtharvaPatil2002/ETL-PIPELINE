{{ config(materialized='view') }}

select
    cast(target_id as varchar) as target_id,
    cast(rep_id as varchar) as rep_id,
    cast(product_id as varchar) as product_id,
    case
        when regexp_like(cast(target_month as varchar), '^\d{4}-\d{2}$')
            then cast(date_parse(cast(target_month as varchar) || '-01', '%Y-%m-%d') as date)
        when regexp_like(cast(target_month as varchar), '^\d{4}-\d{2}-\d{2}')
            then cast(date_parse(substr(cast(target_month as varchar), 1, 10), '%Y-%m-%d') as date)
        else try(cast(target_month as date))
    end as target_month,
    cast(target_units as double) as target_units,
    cast(target_revenue as double) as target_revenue
from {{ source('pharma_raw', 'targets') }}
where rep_id is not null