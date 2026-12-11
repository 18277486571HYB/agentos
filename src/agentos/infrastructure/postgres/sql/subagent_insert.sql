-- 新增 Sub-Agent 委派记录（同一 parent_task_id + parent_tool_call_id 幂等）。
INSERT INTO subagent_delegations (
    id, tenant_id, root_task_id, root_session_id,
    parent_task_id, parent_session_id, parent_tool_call_id,
    child_session_id, child_task_id, mode, context_mode,
    role, prompt, model_tier, resolved_model, spawn_depth,
    status, awaiting_parent, wait_mode, wait_group_id,
    result_summary, turn_count, created_at, updated_at, finished_at
)
VALUES (
    $1, $2, $3, $4,
    $5, $6, $7,
    $8, $9, $10, $11,
    $12, $13, $14, $15, $16,
    $17, $18, $19, $20,
    $21, $22, $23, $24, $25
)
ON CONFLICT (tenant_id, parent_task_id, parent_tool_call_id)
DO NOTHING
RETURNING id, tenant_id, root_task_id, root_session_id,
          parent_task_id, parent_session_id, parent_tool_call_id,
          child_session_id, child_task_id, mode, context_mode,
          role, prompt, model_tier, resolved_model, spawn_depth,
          status, awaiting_parent, wait_mode, wait_group_id,
          result_summary, turn_count, created_at, updated_at, finished_at;
