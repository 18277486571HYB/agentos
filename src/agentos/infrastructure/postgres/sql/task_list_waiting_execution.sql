-- 跨租户列举等待 Execution 完成的任务（WaitingExecutionSweeper 兜底扫描用）。
-- waiting_execution 不在 RecoveryScanner 候选内（完成通知驱动恢复），本查询
-- 是它的 liveness 兜底来源：只取挂起超过阈值仍未恢复的任务，避免误抢
-- 正常等待中的批次。
-- 走 BYPASSRLS 控制通道；每轮限量，剩余下轮继续。
-- 参数：$1=before, $2=limit
SELECT id, tenant_id, session_id, recovery_generation
FROM tasks
WHERE status = 'waiting_execution'
  AND updated_at < $1
ORDER BY updated_at ASC
LIMIT $2;
