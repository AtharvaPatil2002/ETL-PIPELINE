{{ config(materialized='table') }}

select
    product_id,
    product_name,
    therapeutic_area,
    list_price,
    currency
from {{ ref('stg_products') }}