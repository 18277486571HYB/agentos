-- 释放 Execution 租约：token 不匹配时静默忽略（已被接管）。
-- 参数：$1=execution_id, $2=worker_id, $3=fencing_token
DELETE FROM execution_leases
WHERE execution_id  = $1::uuid
  AND worker_id     = $2
  AND fencing_token = $3;
