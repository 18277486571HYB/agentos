-- 列出父任务名下所有仍在运行中的子 Agent（用于级联取消）。
-- 参数：$1=tenant_id, $2=parent_task_id
SELECT id, tenant_id, root_task_id, root_session_id,
       parent_task_id, parent_session_id, parent_tool_call_id,
       child_session_id, child_task_id, mode, context_mode,
       role, prompt, model_tier, resolved_model, spawn_depth,
       status, awaiting_parent, wait_mode, wait_group_id,
       result_summary, turn_count, created_at, updated_at, finished_at
FROM subagent_delegations
WHERE tenant_id = $1
  AND parent_task_id = $2
  AND status = 'running'
ORDER BY created_at ASC;
