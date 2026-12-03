with s as (select count(*) n, sum(paid_amount) p from {{ ref('stg_claims') }}),
     g as (select sum(claim_count) n, sum(paid_amount) p from {{ ref('claims_monthly') }})
select s.n, g.n from s, g where s.n <> g.n or abs(s.p - g.p) > 0.01
