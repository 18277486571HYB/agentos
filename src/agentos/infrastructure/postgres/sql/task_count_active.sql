-- 统计租户未结束的 Task 数量（套餐「在途任务」上限判断用）
-- 参数：$1=tenant_id
SELECT count(*)::int AS active_count
FROM tasks
WHERE tenant_id = $1
  AND status IN ('pending', 'running', 'waiting', 'paused');
