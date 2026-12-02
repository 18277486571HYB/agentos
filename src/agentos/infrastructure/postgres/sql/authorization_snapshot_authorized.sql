-- 按用户和权限码查询当前本地授权副本。
-- 参数：$1=tenant_id, $2=user_id, $3=permission_codes text[], $4=system_code
SELECT permission_code
FROM authorization_snapshot_grants
WHERE tenant_id = $1
  AND system_code = $4
  AND user_id = $2
  AND permission_code = ANY($3::text[])
  AND snapshot_version = (
      SELECT version FROM authorization_snapshot_state
      WHERE tenant_id = $1 AND system_code = $4 AND status = 'READY'
  );
