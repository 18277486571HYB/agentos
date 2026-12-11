-- 查询同一根任务调用树的全部 Sub-Agent 节点（按层级和创建时间升序）。
-- 参数：$1=tenant_id, $2=root_task_id
SELECT id, tenant_id, root_task_id, root_session_id,
       parent_task_id, parent_session_id, parent_tool_call_id,
       child_session_id, child_task_id, mode, context_mode,
       role, prompt, model_tier, resolved_model, spawn_depth,
       status, awaiting_parent, wait_mode, wait_group_id,
       result_summary, turn_count, created_at, updated_at, finished_at
FROM subagent_delegations
WHERE tenant_id = $1
  AND root_task_id = $2
ORDER BY spawn_depth ASC, created_at ASC;
