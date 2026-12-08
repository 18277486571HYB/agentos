-- 按精确 id 原子重排队一条 RUNNING 且 Execution Lease 已过期的执行。
-- 与旧 requeue_stale（批量）不同：目标行由调用方指定，FOR UPDATE SKIP LOCKED
-- 保证并发扫描器只有一个命中；未命中（已被处理 / attempt 用尽 / lease 仍有效）
-- 返回空，调用方静默跳过。attempt 由 Worker 领取（start）时递增，此处保持当前值
-- 避免重排队与领取双重递增，同时确保 Outbox 幂等键不撞初始提交（attempt=0）。
-- 参数：$1=execution_id, $2=tenant_id, $3=now
WITH target AS (
    SELECT e.id
    FROM executions AS e
    LEFT JOIN execution_leases AS l ON l.execution_id = e.id
    WHERE e.id = $1::uuid
      AND e.tenant_id = $2
      AND e.status = 'running'
      AND e.attempt < e.max_attempts
      AND (l.execution_id IS NULL OR l.expires_at < $3)
    FOR UPDATE OF e SKIP LOCKED
)
UPDATE executions AS e
SET status        = 'queued',
    worker_id     = NULL,
    fencing_token = 0,
    started_at    = NULL,
    heartbeat_at  = NULL
FROM target AS t
WHERE e.id = t.id
RETURNING e.id, e.tenant_id, e.user_id, e.task_id, e.run_id, e.step_id,
          e.tool_call_id, e.operation_id, e.tool_name, e.mode, e.status,
          e.worker_id, e.fencing_token, e.attempt, e.max_attempts,
          e.timeout_seconds, e.idempotency_key, e.external_ref, e.result_ref,
          e.result, e.progress, e.error,
          e.created_at, e.started_at, e.heartbeat_at, e.finished_at;
