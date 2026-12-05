-- 在当前事务中锁定并验证 Task 的 fencing lease。
-- 时间统一取数据库 NOW()，避免 Worker 与 PostgreSQL 时钟偏差。
-- 参数：$1=task_id, $2=worker_id, $3=fencing_token
SELECT 1
FROM task_leases
WHERE task_id = $1::text
  AND worker_id = $2
  AND fencing_token = $3
  AND expires_at > NOW()
FOR UPDATE;
