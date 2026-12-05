-- 在当前事务中锁定并验证 Execution 的 fencing lease（FOR UPDATE 行锁）。
-- fenced 终态写入前调用；与 execution_update_status_fenced 的 CTE 校验同语义。
-- 时间统一取数据库 NOW()。
-- 参数：$1=execution_id, $2=worker_id, $3=fencing_token
SELECT 1
FROM execution_leases
WHERE execution_id  = $1::uuid
  AND worker_id     = $2
  AND fencing_token = $3
  AND expires_at > NOW()
FOR UPDATE;
