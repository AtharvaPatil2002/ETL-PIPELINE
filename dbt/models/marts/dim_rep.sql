{{ config(materialized='table') }}

select
    rep_id,
    rep_name,
    email,
    hire_date,
    territory_id,
    manager_id,
    status
from {{ ref('stg_reps') }}