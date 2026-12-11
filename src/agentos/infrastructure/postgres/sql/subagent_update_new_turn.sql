-- Continuable 子会话接收新指令开启新一轮 Task。
-- 参数：$1=tenant_id, $2=id, $3=parent_task_id, $4=child_task_id, $5=prompt,
--       $6=awaiting_parent, $7=wait_mode, $8=wait_group_id, $9=updated_at,
--       $10=parent_tool_call_id
UPDATE subagent_delegations
SET parent_task_id = $3,
    child_task_id = $4,
    prompt = $5,
    status = 'running',
    awaiting_parent = $6,
    wait_mode = $7,
    wait_group_id = $8,
    result_summary = NULL,
    turn_count = turn_count + 1,
    updated_at = $9,
    parent_tool_call_id = $10,
    finished_at = NULL
WHERE tenant_id = $1
  AND id = $2
RETURNING id, tenant_id, root_task_id, root_session_id,
          parent_task_id, parent_session_id, parent_tool_call_id,
          child_session_id, child_task_id, mode, context_mode,
          role, prompt, model_tier, resolved_model, spawn_depth,
          status, awaiting_parent, wait_mode, wait_group_id,
          result_summary, turn_count, created_at, updated_at, finished_at;
