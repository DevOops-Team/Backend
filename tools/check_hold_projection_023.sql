-- Read-only preflight. Run with Backend's existing PG* (backend_ro), not data_app.
-- psql -X -v ON_ERROR_STOP=1 -f tools/check_hold_projection_023.sql
BEGIN READ ONLY;
DO $$
BEGIN
 IF to_regclass('data.v_recovery_hold_state') IS NULL OR to_regclass('data.v_recovery_hold_requests') IS NULL THEN
  RAISE EXCEPTION 'HOLD projection views are missing';
 END IF;
 IF NOT has_table_privilege(current_user, 'data.v_recovery_hold_state', 'SELECT') OR
    NOT has_table_privilege(current_user, 'data.v_recovery_hold_requests', 'SELECT') THEN
  RAISE EXCEPTION 'HOLD projection SELECT privilege is missing';
 END IF;
 IF COALESCE(obj_description('data.v_recovery_hold_requests'::regclass, 'pg_class'), '') NOT LIKE '%023:%' THEN
  RAISE EXCEPTION '023 contract marker not found; verify migration before enabling hold_control';
 END IF;
 IF EXISTS (SELECT 1 FROM data.v_recovery_hold_requests
 WHERE COALESCE(request->>'action','') NOT IN ('recheck_fault','recheck_after_repair')
 OR request->>'handler' IS DISTINCT FROM CASE request->>'action' WHEN 'recheck_fault' THEN 'classifier' WHEN 'recheck_after_repair' THEN 'controller' END
 OR request->'status'->>'handler' IS DISTINCT FROM request->>'handler') THEN
  RAISE EXCEPTION 'Invalid action/handler in HOLD projection';
 END IF;
END $$;
SELECT count(*) AS projected_states FROM data.v_recovery_hold_state;
SELECT count(*) AS invalid_action_handler FROM data.v_recovery_hold_requests
WHERE request->>'action' NOT IN ('recheck_fault','recheck_after_repair')
 OR request->>'handler' IS DISTINCT FROM CASE request->>'action' WHEN 'recheck_fault' THEN 'classifier' WHEN 'recheck_after_repair' THEN 'controller' END
 OR request->'status'->>'handler' IS DISTINCT FROM request->>'handler';
ROLLBACK;
