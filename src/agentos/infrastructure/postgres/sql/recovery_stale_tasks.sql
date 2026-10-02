-- 扫描租约已超时但 Task 仍处于非终态的记录（等待恢复）
-- 参数：$1=now（TIMESTAMPTZ）
SELECT t.id AS task_id, t.tenant_id
FROM tasks t
LEFT JOIN task_leases l ON l.task_id = t.id::text
WHERE t.status IN ('running', 'waiting', 'paused')
  AND (
      l.task_id IS NULL              -- 没有租约（Worker 崩溃未创建租约）
      OR l.expires_at < $1           -- 租约已超时
  );
