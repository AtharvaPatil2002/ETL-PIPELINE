{{ config(materialized='table') }}

select
    cast('below_threshold' as varchar) as slab_tier,
    cast(0.00 as double) as min_attainment,
    cast(0.7999 as double) as max_attainment,
    cast(0.00 as double) as payout_rate
union all
select
    cast('tier_1' as varchar),
    cast(0.80 as double),
    cast(0.9999 as double),
    cast(0.05 as double)
union all
select
    cast('tier_2' as varchar),
    cast(1.00 as double),
    cast(1.1999 as double),
    cast(0.10 as double)
union all
select
    cast('accelerator' as varchar),
    cast(1.20 as double),
    cast(999.00 as double),
    cast(0.15 as double)