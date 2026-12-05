-- 统计租户未结束的 Task 数量（套餐「在途任务」上限判断用）
-- waiting_execution 是挂起等待长工具执行，仍占用在途名额，计入。
-- 参数：$1=tenant_id
SELECT count(*)::int AS active_count
FROM tasks
WHERE tenant_id = $1
  AND status IN ('pending', 'running', 'waiting', 'waiting_execution', 'paused');
