-- 查询 PENDING 状态的 Task 列表，Worker 拾取用（跨租户，按 created_at 升序）
-- 参数：$1=limit
SELECT id, tenant_id, session_id, agent_run_id, status,
       input_message, output_message, error_message,
       lease_id, metadata, created_at, updated_at, finished_at
FROM tasks
WHERE status = 'pending'
ORDER BY created_at ASC
LIMIT $1;
