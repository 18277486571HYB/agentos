-- 统计单个父任务已派生的子 Agent 总数。
-- 参数：$1=tenant_id, $2=parent_task_id
SELECT COUNT(*)::INTEGER AS total
FROM subagent_delegations
WHERE tenant_id = $1
  AND parent_task_id = $2;
