-- 审批决策/过期后的恢复重投：WAITING 任务代次 +1 并回到可领取状态。
-- 决策与重投必须同一事务（调用方在 UoW 内先 save(approval) 再执行本语句
-- 再 publish outbox），保证「决策事实 → 恢复命令」原子生效。
-- CAS status='waiting'：任务已被取消/终态时返回 0 行，调用方据此识别竞态
-- （决策时任务还没翻 WAITING 等），只保留决策事实，由 sweeper 兜底重投。
-- 参数：$1=task_id, $2=tenant_id, $3=updated_at
UPDATE tasks
SET recovery_generation = recovery_generation + 1,
    recovery_claimed_until = NULL,
    updated_at = $3
WHERE id = $1
  AND tenant_id = $2
  AND status = 'waiting'
RETURNING id, tenant_id, session_id, recovery_generation;
