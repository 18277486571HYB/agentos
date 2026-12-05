-- 新增 Execution 执行记录。
-- 幂等：UNIQUE(tenant_id, idempotency_key) 由数据库兜底并发提交；
-- 冲突时 DO NOTHING 并返回空（调用方据此回落 get_by_tool_call 读取原记录）。
-- 参数：$1=id, $2=tenant_id, $3=user_id, $4=task_id, $5=run_id, $6=step_id,
--       $7=tool_call_id, $8=operation_id, $9=tool_name, $10=mode, $11=status,
--       $12=max_attempts, $13=timeout_seconds, $14=idempotency_key,
--       $15=progress, $16=created_at, $17=operation_id_override(可选)
INSERT INTO executions (
    id, tenant_id, user_id, task_id, run_id, step_id,
    tool_call_id, operation_id, tool_name, mode, status,
    attempt, max_attempts, timeout_seconds, idempotency_key,
    progress, created_at
) VALUES (
    $1::uuid, $2, $3, $4::uuid, $5::uuid, $6,
    $7, COALESCE($17, $8), $9, $10, $11,
    0, $12, $13, $14,
    $15::jsonb, $16
)
ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
RETURNING id;
