-- 查询 Execution 当前租约。
-- 参数：$1=execution_id
SELECT execution_id, worker_id, fencing_token, acquired_at, expires_at
FROM execution_leases
WHERE execution_id = $1::uuid;
