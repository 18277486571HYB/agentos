-- inline 同步路径的状态更新：无 Execution Lease（执行与提交同进程完成），
-- 仅按预期状态 CAS，防止并发迁移。
-- 返回空行 = CAS 未命中（已被其他路径迁移），调用方不得覆盖。
-- 参数：$1=id, $2=tenant_id, $3=status, $4=worker_id, $5=error,
--       $6=result, $7=result_ref, $8=external_ref,
--       $9=started_at, $10=heartbeat_at, $11=finished_at, $12=attempt,
--       $13=expected_status
UPDATE executions
SET status         = $3,
    worker_id      = $4,
    error          = $5,
    result         = $6::jsonb,
    result_ref     = $7,
    external_ref   = $8,
    started_at     = COALESCE($9, started_at),
    heartbeat_at   = COALESCE($10, heartbeat_at),
    finished_at    = $11,
    attempt        = $12
WHERE id = $1::uuid
  AND tenant_id = $2
  AND ($13::text IS NULL OR status = $13::text)
RETURNING id;
