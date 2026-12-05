-- 使用当前有效的 Task lease 原子更新 Task。
-- lease 校验时间统一取数据库 NOW()，避免 Worker 与 PostgreSQL 时钟偏差。
-- 参数：$1=id, $2=tenant_id, $3=agent_run_id, $4=status,
--       $5=output_message, $6=error_message, $7=lease_id,
--       $8=metadata, $9=updated_at, $10=finished_at,
--       $11=worker_id, $12=fencing_token, $14=expected_status
WITH valid_lease AS (
    SELECT task_id
    FROM task_leases
    WHERE task_id = $1::text
      AND worker_id = $11
      AND fencing_token = $12
      AND expires_at > NOW()
    FOR UPDATE
)
UPDATE tasks AS t
SET agent_run_id   = $3,
    status         = $4,
    output_message = $5,
    error_message  = $6,
    lease_id       = $7,
    metadata       = $8::jsonb,
    updated_at     = $9,
    finished_at    = $10
FROM valid_lease
WHERE t.id = $1::uuid
  AND t.tenant_id = $2
  AND ($14::text IS NULL OR t.status = $14::text)
  AND valid_lease.task_id = $1::text
RETURNING t.id;
