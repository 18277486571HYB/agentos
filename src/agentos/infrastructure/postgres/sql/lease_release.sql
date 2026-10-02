-- 释放租约：仅当 worker_id 和 fencing_token 均匹配时删除。
-- token 不匹配时静默忽略（租约已被接管，无需操作）。
-- 参数：$1=task_id, $2=worker_id, $3=fencing_token
DELETE FROM task_leases
WHERE task_id       = $1
  AND worker_id     = $2
  AND fencing_token = $3;
