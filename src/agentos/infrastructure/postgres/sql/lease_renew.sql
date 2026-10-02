-- 续租：更新 expires_at；仅当 worker_id 和 fencing_token 均匹配时生效。
-- token 不匹配说明租约已被其他 Worker 接管，返回 NULL，Worker 必须停止执行。
-- 参数：$1=expires_at, $2=task_id, $3=worker_id, $4=fencing_token
UPDATE task_leases
SET expires_at = $1
WHERE task_id       = $2
  AND worker_id     = $3
  AND fencing_token = $4
RETURNING task_id, worker_id, fencing_token, acquired_at, expires_at;
