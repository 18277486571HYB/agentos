-- 仅当 Execution Lease 已缺失或过期时按预期状态 CAS 更新执行记录（Recovery 专用）。
-- 防止 Recovery 误杀仍在正常续租的活 Worker：与 execution_requeue_by_id.sql 同口径
-- 校验 execution_leases，且使用 FOR UPDATE OF e SKIP LOCKED 防止多扫描器并发竞争。
-- 参数：$1=id, $2=tenant_id, $3=status, $4=worker_id, $5=error,
--       $6=result, $7=result_ref, $8=external_ref,
--       $9=started_at, $10=heartbeat_at, $11=finished_at, $12=attempt,
--       $13=expected_status, $14=now
WITH target AS (
    SELECT e.id
    FROM executions AS e
    LEFT JOIN execution_leases AS l ON l.execution_id = e.id
    WHERE e.id = $1::uuid
      AND e.tenant_id = $2
      AND e.status = $13::text
      AND (l.execution_id IS NULL OR l.expires_at < $14)
    FOR UPDATE OF e SKIP LOCKED
)
UPDATE executions AS e
SET status       = $3,
    worker_id    = $4,
    error        = $5,
    result       = $6::jsonb,
    result_ref   = $7,
    external_ref = $8,
    started_at   = COALESCE($9, e.started_at),
    heartbeat_at = COALESCE($10, e.heartbeat_at),
    finished_at  = $11,
    attempt      = $12
FROM target AS t
WHERE e.id = t.id
RETURNING e.id;
