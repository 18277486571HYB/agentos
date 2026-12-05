-- 更新执行心跳（Worker 续租时同步调用，Recovery 据此判定存活）。
-- 参数：$1=execution_id, $2=tenant_id
UPDATE executions
SET heartbeat_at = NOW()
WHERE id = $1::uuid
  AND tenant_id = $2
  AND status = 'running';
