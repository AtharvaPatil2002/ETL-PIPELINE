{{ config(materialized='view') }}

select
    cast(territory_id as varchar) as territory_id,
    cast(territory_name as varchar) as territory_name,
    cast(zone as varchar) as zone
from {{ source('pharma_raw', 'territories') }}
where territory_id is not null