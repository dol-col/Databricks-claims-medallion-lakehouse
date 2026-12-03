-- Account-level groups (create in the account console): claims_engineers, claims_admin,
-- phi_readers, tenant_T01 ... tenant_T05.
GRANT USE CATALOG ON CATALOG claims_lakehouse TO `claims_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA claims_lakehouse.bronze TO `claims_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA claims_lakehouse.silver TO `claims_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA claims_lakehouse.gold   TO `claims_engineers`;

-- Tenant analysts read gold only; they never see bronze/silver.
GRANT USE CATALOG ON CATALOG claims_lakehouse TO `tenant_T01`, `tenant_T02`, `tenant_T03`, `tenant_T04`, `tenant_T05`;
GRANT USE SCHEMA, SELECT ON SCHEMA claims_lakehouse.gold TO `tenant_T01`, `tenant_T02`, `tenant_T03`, `tenant_T04`, `tenant_T05`;
