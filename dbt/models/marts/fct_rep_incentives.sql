{{ config(materialized='table') }}

select
    a.rep_id,
    a.sales_month,
    a.actual_sales_amount,
    a.target_amount,
    a.attainment_ratio,
    s.slab_tier,
    s.payout_rate,
    a.actual_sales_amount * s.payout_rate as incentive_payout_amount
from {{ ref('int_rep_attainment') }} as a
left join {{ ref('incentive_slabs') }} as s
    on a.attainment_ratio >= s.min_attainment
   and a.attainment_ratio <= s.max_attainment