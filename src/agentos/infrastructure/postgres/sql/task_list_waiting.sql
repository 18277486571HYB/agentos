-- 跨租户列举 WAITING 状态任务（ApprovalExpirySweeper 兜底重投用）。
-- waiting 不在 RecoveryScanner 候选内（决策/超时驱动），这里是等待任务
-- liveness 的兜底来源：发现「WAITING 且无 PENDING 审批单」即重投。
-- 走 BYPASSRLS 控制通道；每轮限量，剩余下轮继续。
-- 参数：$1=limit
SELECT id, tenant_id, session_id, recovery_generation
FROM tasks
WHERE status = 'waiting'
ORDER BY updated_at ASC
LIMIT $1;
