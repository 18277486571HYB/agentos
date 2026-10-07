-- 验证 Worker 是否仍持有当前 Task 的有效 fencing token。
-- 参数：$1=task_id, $2=worker_id, $3=fencing_token, $4=now
SELECT 1
FROM task_leases
WHERE task_id = $1
  AND worker_id = $2
  AND fencing_token = $3
  AND expires_at > $4;
