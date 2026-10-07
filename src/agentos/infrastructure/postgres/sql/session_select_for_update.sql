-- 按租户和 ID 锁定并读取 Session，供并发任务准入控制。
-- 参数：$1=session_id, $2=tenant_id
SELECT id, tenant_id, user_id, title, status, metadata, config,
       created_at, updated_at
FROM sessions
WHERE id = $1
  AND tenant_id = $2
FOR UPDATE;
