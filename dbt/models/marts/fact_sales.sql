{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partitioned_by=['sales_month'],
    file_format='parquet'
) }}

select
    t.transaction_id,
    cast(date_format(cast(t.transaction_date as date), '%Y%m%d') as integer) as date_key,
    t.rep_id,
    t.product_id,
    t.territory_id,
    t.customer_id,
    t.customer_type,
    cast(t.transaction_date as date) as transaction_date,
    cast(t.quantity as bigint) as quantity,
    cast(t.unit_price as double) as unit_price,
    cast(t.discount_pct as double) as discount_pct,
    cast(t.net_amount as double) as net_sales_amount,
    t.currency,
    t.created_at,
    t.is_valid_ref,
    date_format(date_trunc('month', cast(t.transaction_date as date)), '%Y-%m-%d') as sales_month
from {{ ref('stg_transactions') }} as t