select claim_id, tenant_id, service_date, program_code, claim_status, billed_amount, paid_amount,
       telehealth_flag, updated_at, date_trunc('month', service_date) as claim_month
from {{ source('silver', 'claims') }}
