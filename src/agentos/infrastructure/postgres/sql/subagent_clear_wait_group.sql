-- 在 wait_any 触发唤醒时解除同等待组内其余子 Agent 的等待标记（保留其在后台继续执行）。
-- 参数：$1=tenant_id, $2=parent_task_id, $3=wait_group_id, $4=updated_at
UPDATE subagent_delegations
SET awaiting_parent = FALSE,
    updated_at = $4
WHERE tenant_id = $1
  AND parent_task_id = $2
  AND wait_group_id = $3
  AND awaiting_parent = TRUE;
