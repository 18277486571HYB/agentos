-- 原子领取一批 QUEUED 执行：FOR UPDATE SKIP LOCKED 保证多 Worker 并发
-- 领取不重复；领取即 QUEUED→RUNNING 并写入 worker_id / fencing_token / attempt+1。
-- fencing_token 由 ExecutionLease 先行 acquire 获得，此处写入执行记录。
-- 参数：$1=worker_id, $2=fencing_token, $3=limit, $4=now
WITH candidates AS (
    SELECT id
    FROM executions
    WHERE status = 'queued'
    ORDER BY created_at ASC, id ASC
    FOR UPDATE SKIP LOCKED
    LIMIT $3
)
UPDATE executions AS e
SET status        = 'running',
    worker_id     = $1,
    fencing_token = $2,
    attempt       = e.attempt + 1,
    started_at    = $4,
    heartbeat_at  = $4
FROM candidates AS c
WHERE e.id = c.id
RETURNING e.id, e.tenant_id, e.user_id, e.task_id, e.run_id, e.step_id,
          e.tool_call_id, e.operation_id, e.tool_name, e.mode, e.status,
          e.worker_id, e.fencing_token, e.attempt, e.max_attempts,
          e.timeout_seconds, e.idempotency_key, e.external_ref, e.result_ref,
          e.result, e.progress, e.error,
          e.created_at, e.started_at, e.heartbeat_at, e.finished_at;
