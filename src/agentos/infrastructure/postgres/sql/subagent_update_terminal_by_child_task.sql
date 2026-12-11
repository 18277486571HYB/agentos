-- 子 Task 进入终态时同步更新委托状态与结果摘要。
-- 参数：$1=tenant_id, $2=child_task_id, $3=status, $4=result_summary, $5=finished_at
UPDATE subagent_delegations
SET status = $3,
    result_summary = $4,
    awaiting_parent = FALSE,
    updated_at = $5,
    finished_at = $5
WHERE tenant_id = $1
  AND child_task_id = $2
  AND status = 'running'
RETURNING id, tenant_id, root_task_id, root_session_id,
          parent_task_id, parent_session_id, parent_tool_call_id,
          child_session_id, child_task_id, mode, context_mode,
          role, prompt, model_tier, resolved_model, spawn_depth,
          status, awaiting_parent, wait_mode, wait_group_id,
          result_summary, turn_count, created_at, updated_at, finished_at;
