{{ config(materialized='view') }}

select
    cast(product_id as varchar) as product_id,
    cast(product_name as varchar) as product_name,
    cast(therapeutic_area as varchar) as therapeutic_area,
    cast(list_price as double) as list_price,
    cast(currency as varchar) as currency
from {{ source('pharma_raw', 'products') }}
where product_id is not null