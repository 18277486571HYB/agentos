-- 读取某租户在当前 READY 版本下的全部授权行。
-- 用途：进程重启后回填进程内缓存，避免后续每次请求都走「未命中查库」。
-- 参数：$1=tenant_id, $2=system_code
SELECT user_id, permission_code
FROM authorization_snapshot_grants
WHERE tenant_id = $1
  AND system_code = $2
  AND snapshot_version = (
      SELECT version FROM authorization_snapshot_state
      WHERE tenant_id = $1 AND system_code = $2 AND status = 'READY'
  );
