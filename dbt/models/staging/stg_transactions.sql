{{ config(materialized='view') }}

select
    cast(transaction_id as varchar) as transaction_id,
    cast(rep_id as varchar) as rep_id,
    cast(product_id as varchar) as product_id,
    cast(territory_id as varchar) as territory_id,
    cast(transaction_date as date) as transaction_date,
    cast(customer_id as varchar) as customer_id,
    cast(customer_type as varchar) as customer_type,
    cast(quantity as double) as quantity,
    cast(unit_price as bigint) as unit_price,
    cast(net_amount as double) as net_amount,
    cast(discount_pct as double) as discount_pct,  
    cast(currency as varchar) as currency,
    cast(created_at as varchar) as created_at,
    cast(is_valid_ref as varchar) as is_valid_ref
from {{ source('pharma_raw', 'transactions') }}
where transaction_id is not null