{{ config(materialized='view') }}

select
    cast(rep_id as varchar) as rep_id,
    cast(rep_name as varchar) as rep_name,
    cast(email as varchar) as email,
    cast(hire_date as date) as hire_date,
    cast(territory_id as varchar) as territory_id,
    cast(manager_id as varchar) as manager_id,
    cast(status as varchar) as status
from {{ source('pharma_raw', 'reps') }}
where rep_id is not null