-- Multi-tenant isolation: row filter on tenant_id, column mask on member_id.
CREATE OR REPLACE FUNCTION claims_lakehouse.governance.tenant_filter(tenant_id STRING)
RETURN is_account_group_member('claims_admin')
    OR is_account_group_member(concat('tenant_', tenant_id));

CREATE OR REPLACE FUNCTION claims_lakehouse.governance.mask_member_id(member_id STRING)
RETURN CASE WHEN is_account_group_member('phi_readers') THEN member_id
            ELSE concat('***', right(member_id, 2)) END;

ALTER TABLE claims_lakehouse.silver.claims
    SET ROW FILTER claims_lakehouse.governance.tenant_filter ON (tenant_id);
ALTER TABLE claims_lakehouse.silver.claims
    ALTER COLUMN member_id SET MASK claims_lakehouse.governance.mask_member_id;
ALTER TABLE claims_lakehouse.gold.claims_monthly
    SET ROW FILTER claims_lakehouse.governance.tenant_filter ON (tenant_id);

-- Verify as different principals: a tenant_T01 member should only see T01 rows and masked member_id.
-- SELECT tenant_id, count(*) FROM claims_lakehouse.silver.claims GROUP BY tenant_id;
