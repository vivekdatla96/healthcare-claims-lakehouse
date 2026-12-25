select
    icd10_code,
    cpt_code,
    specialty,
    count(*)                                                     as claim_count,
    count(*) filter (where claim_status = 'PAID')                as paid_claims,
    count(*) filter (where claim_status = 'DENIED')              as denied_claims,
    round(
        count(*) filter (where claim_status = 'DENIED')::double
        / nullif(count(*) filter (where is_adjudicated), 0), 4
    )                                                            as denial_rate,
    sum(billed_amount)                                           as total_billed,
    coalesce(sum(allowed_amount), 0)                             as total_allowed,
    coalesce(sum(paid_amount), 0)                                as total_paid,
    round(
        coalesce(sum(paid_amount), 0)
        / nullif(count(*) filter (where claim_status = 'PAID'), 0), 2
    )                                                            as avg_paid_per_paid_claim
from {{ ref('fct_claims') }}
group by 1, 2, 3
