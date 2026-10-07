-- 在当前事务中锁定并验证 Task 的 fencing lease。
-- 参数：$1=task_id, $2=worker_id, $3=fencing_token, $4=now
SELECT 1
FROM task_leases
WHERE task_id = $1
  AND worker_id = $2
  AND fencing_token = $3
  AND expires_at > $4
FOR UPDATE;
