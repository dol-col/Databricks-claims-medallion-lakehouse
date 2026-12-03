select tenant_id, claim_month, program_code, count(*) c
from {{ ref('claims_monthly') }} group by 1, 2, 3 having count(*) > 1
