-- 标记若干运行中子 Agent 为被父任务等待。
-- 参数：$1=tenant_id, $2=id[], $3=parent_task_id, $4=wait_mode, $5=wait_group_id, $6=updated_at
UPDATE subagent_delegations
SET parent_task_id = $3,
    awaiting_parent = TRUE,
    wait_mode = $4,
    wait_group_id = $5,
    updated_at = $6
WHERE tenant_id = $1
  AND id = ANY($2::uuid[])
  AND status = 'running';
