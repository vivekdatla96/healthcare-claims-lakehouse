select
    service_month,
    plan_code_at_service                                         as plan_code,
    count(*)                                                     as claim_count,
    count(distinct member_token)                                 as unique_members,
    count(*) filter (where in_network)                           as in_network_claims,
    round(
        count(*) filter (where in_network)::double
        / nullif(count(*), 0), 4
    )                                                            as in_network_rate,
    sum(billed_amount)                                           as total_billed,
    coalesce(sum(allowed_amount), 0)                             as total_allowed,
    coalesce(sum(paid_amount), 0)                                as total_paid,
    sum(member_responsibility)                                   as total_member_responsibility,
    round(
        coalesce(sum(paid_amount), 0) / nullif(count(distinct member_token), 0), 2
    )                                                            as paid_per_claimant
from {{ ref('fct_claims') }}
group by 1, 2
