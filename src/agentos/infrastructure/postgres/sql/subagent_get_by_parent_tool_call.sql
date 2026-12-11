-- 按父 Task 与触发 tool_call_id 查询幂等委托记录。
-- 参数：$1=tenant_id, $2=parent_task_id, $3=parent_tool_call_id
SELECT id, tenant_id, root_task_id, root_session_id,
       parent_task_id, parent_session_id, parent_tool_call_id,
       child_session_id, child_task_id, mode, context_mode,
       role, prompt, model_tier, resolved_model, spawn_depth,
       status, awaiting_parent, wait_mode, wait_group_id,
       result_summary, turn_count, created_at, updated_at, finished_at
FROM subagent_delegations
WHERE tenant_id = $1
  AND parent_task_id = $2
  AND parent_tool_call_id = $3;
