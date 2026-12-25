-- Fails if any of the 17 HIPAA Safe Harbor sparsely populated 3-digit ZIP
-- prefixes ever appears unmasked in the gold member dimensions.
{% set restricted = (
    '036', '059', '063', '102', '203', '556', '692', '790', '821',
    '823', '830', '831', '878', '879', '884', '890', '893'
) %}
select 'dim_member_scd' as model, member_token, zip3
from {{ ref('dim_member_scd') }}
where zip3 in {{ restricted }}
union all
select 'dim_member' as model, member_token, zip3
from {{ ref('dim_member') }}
where zip3 in {{ restricted }}
