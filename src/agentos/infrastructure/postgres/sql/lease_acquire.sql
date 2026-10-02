-- 获取或创建租约（INSERT ... ON CONFLICT）：
-- 若不存在则插入；若已存在但已超时则更新（接管）；
-- 若已存在且未超时则不修改（返回 NULL 表示冲突）。
-- fencing_token 在接管时递增，保证旧 Worker 迟到写入被拒绝。
-- 参数：$1=task_id, $2=worker_id, $3=acquired_at, $4=expires_at
INSERT INTO task_leases (task_id, worker_id, fencing_token, acquired_at, expires_at)
VALUES ($1, $2, 1, $3, $4)
ON CONFLICT (task_id) DO UPDATE
    SET worker_id      = EXCLUDED.worker_id,
        fencing_token  = task_leases.fencing_token + 1,
        acquired_at    = EXCLUDED.acquired_at,
        expires_at     = EXCLUDED.expires_at
    WHERE task_leases.expires_at < NOW()
RETURNING task_id, worker_id, fencing_token, acquired_at, expires_at;
