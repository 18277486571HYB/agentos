-- 查询当前租约
-- 参数：$1=task_id
SELECT task_id, worker_id, fencing_token, acquired_at, expires_at
FROM task_leases
WHERE task_id = $1;
