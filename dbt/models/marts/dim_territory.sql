{{ config(materialized='table') }}

select
    territory_id,
    territory_name,
    zone
from {{ ref('stg_territories') }}