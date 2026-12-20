with actual_total as (
    select coalesce(sum(incentive_payout_amount), 0.0) as total_payout
    from {{ ref('fct_rep_incentives') }}
),
expected_total as (
    select coalesce(sum(a.actual_sales_amount * s.payout_rate), 0.0) as total_payout
    from {{ ref('int_rep_attainment') }} as a
    left join {{ ref('incentive_slabs') }} as s
        on a.attainment_ratio >= s.min_attainment
       and a.attainment_ratio <= s.max_attainment
)
select
    actual_total.total_payout,
    expected_total.total_payout
from actual_total
cross join expected_total
where abs(actual_total.total_payout - expected_total.total_payout) > 0.01