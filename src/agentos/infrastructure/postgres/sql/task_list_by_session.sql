-- 分页列出 Session 下的 Task，按 created_at 降序
-- 参数：$1=session_id, $2=tenant_id, $3=limit, $4=offset
SELECT id, tenant_id, session_id, agent_run_id, status,
       input_message, output_message, error_message,
       lease_id, metadata, created_at, updated_at, finished_at
FROM tasks
WHERE session_id = $1
  AND tenant_id = $2
ORDER BY created_at DESC
LIMIT $3 OFFSET $4;
