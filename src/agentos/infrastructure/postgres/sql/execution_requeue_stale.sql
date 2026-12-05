-- Recovery 重排队：领取一批 RUNNING 且 Execution Lease 已过期的执行，
-- 重置为 QUEUED（attempt 由调用方通过 requeue 检查后递增）。
-- 仅适用于本地可幂等重试的任务；UNKNOWN / attempt 用尽的行调用方须改写终态。
-- 参数：$1=limit
WITH candidates AS (
    SELECT e.id
    FROM executions AS e
    LEFT JOIN execution_leases AS l ON l.execution_id = e.id
    WHERE e.status = 'running'
      AND (l.execution_id IS NULL OR l.expires_at < NOW())
    ORDER BY e.heartbeat_at ASC, e.id ASC
    FOR UPDATE OF e SKIP LOCKED
    LIMIT $1
)
UPDATE executions AS e
SET status        = 'queued',
    worker_id     = NULL,
    fencing_token = 0,
    attempt       = e.attempt + 1,
    started_at    = NULL,
    heartbeat_at  = NULL
FROM candidates AS c
WHERE e.id = c.id
RETURNING e.id, e.tenant_id, e.user_id, e.task_id, e.run_id, e.step_id,
          e.tool_call_id, e.operation_id, e.tool_name, e.mode, e.status,
          e.worker_id, e.fencing_token, e.attempt, e.max_attempts,
          e.timeout_seconds, e.idempotency_key, e.external_ref, e.result_ref,
          e.result, e.progress, e.error,
          e.created_at, e.started_at, e.heartbeat_at, e.finished_at;
