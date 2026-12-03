{{ config(unique_key=['tenant_id', 'claim_month', 'program_code']) }}
{# Incremental by month: re-aggregate any tenant/month/program touched by new or updated silver rows. #}
with touched as (
    select distinct tenant_id, claim_month, program_code
    from {{ ref('stg_claims') }}
    {% if is_incremental() %}
    where updated_at > (select coalesce(max(last_updated_at), timestamp'1900-01-01') from {{ this }})
    {% endif %}
)
select c.tenant_id, cast(c.claim_month as date) as claim_month, c.program_code,
       count(*) as claim_count, sum(c.billed_amount) as billed_amount, sum(c.paid_amount) as paid_amount,
       sum(case when c.claim_status = 'DENIED' then 1 else 0 end) as denied_count,
       round(sum(case when c.claim_status = 'DENIED' then 1 else 0 end) / count(*), 4) as denial_rate,
       max(c.updated_at) as last_updated_at
from {{ ref('stg_claims') }} c
join touched t using (tenant_id, claim_month, program_code)
group by 1, 2, 3
