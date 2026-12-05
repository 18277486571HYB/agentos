-- 审批决策/过期后的恢复重投：WAITING 任务代次 +1 并回到可领取状态。
-- 决策与重投必须同一事务（调用方在 UoW 内先 save(approval) 再执行本语句
-- 再 publish outbox），保证「决策事实 → 恢复命令」原子生效。
-- CAS status IN ('waiting','waiting_execution')：两种挂起态共用同一代次
-- 恢复机制（执行完成恢复由 Completion Handler 调用）；任务已被取消/终态
-- 时返回 0 行，调用方据此识别竞态，只保留事实，由 sweeper/recovery 兜底。
-- 参数：$1=task_id, $2=tenant_id, $3=updated_at
UPDATE tasks
SET recovery_generation = recovery_generation + 1,
    recovery_claimed_until = NULL,
    updated_at = $3
WHERE id = $1
  AND tenant_id = $2
  AND status IN ('waiting', 'waiting_execution')
RETURNING id, tenant_id, session_id, status, recovery_generation;
