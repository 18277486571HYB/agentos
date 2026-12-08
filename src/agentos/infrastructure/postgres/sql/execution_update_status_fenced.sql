-- durable 路径的 fenced 状态更新：与 execution_update_status 相同的列更新，
-- 额外在 CTE 中校验当前 Worker 持有有效 Execution Lease
-- （worker_id + fencing_token + expires_at > NOW()，数据库 NOW() 判定），
-- 任一不匹配则整个 UPDATE 零行命中，旧 Worker 迟到写入被拒。
-- 参数：$1=id, $2=tenant_id, $3=status, $4=worker_id, $5=error,
--       $6=result, $7=result_ref, $8=external_ref,
--       $9=started_at, $10=heartbeat_at, $11=finished_at,
--       $12=fencing_token, $13=expected_status, $14=attempt
WITH valid_lease AS (
    SELECT execution_id
    FROM execution_leases
    WHERE execution_id = $1::uuid
      AND worker_id = $4
      AND fencing_token = $12::bigint
      AND expires_at > NOW()
    FOR UPDATE
)
UPDATE executions AS e
SET status         = $3,
    worker_id      = $4,
    fencing_token  = $12::bigint,
    attempt        = $14::integer,
    error          = $5,
    result         = $6::jsonb,
    result_ref     = $7,
    external_ref   = $8,
    started_at     = COALESCE($9, e.started_at),
    heartbeat_at   = COALESCE($10, e.heartbeat_at),
    finished_at    = $11
FROM valid_lease
WHERE e.id = $1::uuid
  AND e.tenant_id = $2
  AND ($13::text IS NULL OR e.status = $13::text)
  AND valid_lease.execution_id = $1::uuid
RETURNING e.id;
