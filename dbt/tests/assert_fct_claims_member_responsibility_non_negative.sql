-- Fails if any claim has a negative member out-of-pocket responsibility.
select claim_id, allowed_amount, paid_amount, member_responsibility
from {{ ref('fct_claims') }}
where member_responsibility < 0
