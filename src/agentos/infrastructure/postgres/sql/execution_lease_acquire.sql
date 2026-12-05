-- 获取或创建 Execution 租约（INSERT ... ON CONFLICT），与 task_leases 模式一致：
-- 不存在则插入；已存在但已超时则接管（fencing_token + 1）；
-- 已存在且未超时则不修改（返回 NULL 表示冲突）。
-- Execution 租约独立于 Task 租约：保护工具执行权，token 独立递增。
-- 时间统一取数据库 NOW()。
-- 参数：$1=execution_id, $2=tenant_id, $3=worker_id, $4=ttl_seconds
INSERT INTO execution_leases (execution_id, tenant_id, worker_id, fencing_token, acquired_at, expires_at, renewed_at)
VALUES ($1::uuid, $2, $3, 1, NOW(), NOW() + make_interval(secs => $4::double precision), NOW())
ON CONFLICT (execution_id) DO UPDATE
    SET worker_id      = EXCLUDED.worker_id,
        fencing_token  = execution_leases.fencing_token + 1,
        acquired_at    = EXCLUDED.acquired_at,
        expires_at     = EXCLUDED.expires_at,
        renewed_at     = EXCLUDED.renewed_at
    WHERE execution_leases.expires_at < NOW()
RETURNING execution_id, worker_id, fencing_token, acquired_at, expires_at;
