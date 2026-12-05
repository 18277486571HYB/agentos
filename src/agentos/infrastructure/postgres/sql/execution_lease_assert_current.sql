-- 事务外快查：验证 Worker 是否仍持有当前 Execution 的有效 fencing token。
-- 时间统一取数据库 NOW()。
-- 参数：$1=execution_id, $2=worker_id, $3=fencing_token
SELECT 1
FROM execution_leases
WHERE execution_id  = $1::uuid
  AND worker_id     = $2
  AND fencing_token = $3
  AND expires_at > NOW();
