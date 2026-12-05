-- 续租：更新 expires_at；仅当 worker_id 和 fencing_token 均匹配、且租约尚未
-- 过期时生效。过期即失去执行权：即使租约还没被其他 Worker 接管，原 Worker
-- 也不得把已失效的租约续活（否则 RecoveryScanner 重投后新执行者拿不到租约，
-- 任务会永久卡在 pending）。
-- token 不匹配或租约已过期均返回 NULL，Worker 必须停止执行。
-- 时间统一取数据库 NOW()，避免 Worker 与 PostgreSQL 时钟偏差。
-- 参数：$1=task_id, $2=worker_id, $3=fencing_token, $4=ttl_seconds
UPDATE task_leases
SET expires_at = NOW() + make_interval(secs => $4::double precision)
WHERE task_id       = $1::text
  AND worker_id     = $2
  AND fencing_token = $3
  AND expires_at > NOW()
RETURNING task_id, worker_id, fencing_token, acquired_at, expires_at;
