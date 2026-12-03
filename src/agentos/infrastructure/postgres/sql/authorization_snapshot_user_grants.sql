-- 读取单个账号在当前 READY 版本下的全部权限码（执行闸回库构造上下文用）。
-- 与 authorization_snapshot_all_grants.sql 同口径，只是按 user_id 收窄。
-- 参数：$1=tenant_id, $2=system_code, $3=user_id
SELECT permission_code
FROM authorization_snapshot_grants
WHERE tenant_id = $1
  AND system_code = $2
  AND user_id = $3
  AND snapshot_version = (
      SELECT version FROM authorization_snapshot_state
      WHERE tenant_id = $1 AND system_code = $2 AND status = 'READY'
  );
