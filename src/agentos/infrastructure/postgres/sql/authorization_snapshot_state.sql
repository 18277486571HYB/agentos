-- 查询本地快照状态行
-- 参数：$1=tenant_id, $2=system_code
SELECT tenant_id, system_code, version, synced_at, status
FROM authorization_snapshot_state
WHERE tenant_id = $1
  AND system_code = $2;
