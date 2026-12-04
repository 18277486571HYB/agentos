-- 列出 Task 下全部审批单（全状态，时间升序）。
-- 防重复询问闸用：审批闸建新审批单前检查该任务是否拒绝过同一工具名，
-- 命中则直接拒绝，不再弹审批骚扰审批人。任务内审批单量级个位数，全量
-- 拉回内存过滤即可。
-- 参数：$1=tenant_id, $2=task_id
SELECT id, tenant_id, task_id, run_id, step_id, prompt, status,
       expires_at, decided_by, decision_reason, metadata, created_at, updated_at,
       tool_call_id
FROM approvals
WHERE tenant_id = $1
  AND task_id = $2
ORDER BY created_at ASC;
