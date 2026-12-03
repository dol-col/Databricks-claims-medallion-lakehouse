-- Lineage and audit via system tables (requires system tables enabled on the metastore).
SELECT source_table_full_name, target_table_full_name, event_time
FROM system.access.table_lineage
WHERE target_table_full_name LIKE 'claims_lakehouse.%'
ORDER BY event_time DESC LIMIT 50;

SELECT event_time, user_identity.email, action_name, request_params
FROM system.access.audit
WHERE request_params['full_name_arg'] LIKE 'claims_lakehouse.%'
ORDER BY event_time DESC LIMIT 50;
