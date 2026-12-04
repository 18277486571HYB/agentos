-- 0023：工具执行审批（human-in-the-loop）接线。
--
-- 两个职责：
-- 1. 审批单与挂起 tool_call 的持久关联：模型生成的 call id 不是 UUID，
--    用独立的 TEXT 列存。挂起状态的唯一权威 = approvals.status，
--    Loop 恢复时按 (tenant_id, task_id, tool_call_id) 查审批结论。
-- 2. 等待审批的任务排除出 stale 恢复扫描：waiting 不再被 RecoveryScanner
--    领取重投（等待期没有 lease，靠审批决策/超时 sweeper 驱动 liveness）。
--    当前代码没有任何生产者会写出 waiting 任务，收窄索引对存量库零影响。
--
-- 回滚 / forward-fix：
-- - tool_call_id 列可保留不删（NULL 兼容旧代码）；
-- - 恢复索引如需回退：DROP INDEX 后按原 WHERE (running,waiting,paused) 重建。
-- - 索引使用 IF NOT EXISTS / DROP IF EXISTS，重复执行安全。

-- ── 1. approvals.tool_call_id ──────────────────────────────────────────────

ALTER TABLE approvals ADD COLUMN IF NOT EXISTS tool_call_id TEXT NULL;

CREATE INDEX IF NOT EXISTS idx_approvals_tenant_task_toolcall
    ON approvals (tenant_id, task_id, tool_call_id);

-- ── 2. waiting 排除出恢复扫描 ──────────────────────────────────────────────

DROP INDEX IF EXISTS idx_tasks_recovery_claim;

CREATE INDEX IF NOT EXISTS idx_tasks_recovery_claim
    ON tasks (recovery_claimed_until, updated_at)
    WHERE status IN ('running', 'paused');
