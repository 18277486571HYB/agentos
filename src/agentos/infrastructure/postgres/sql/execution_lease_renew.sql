-- 续租 Execution：仅当 worker_id / fencing_token 匹配且未过期时生效。
-- 过期即失去执行权：过期租约不能被原 Worker 续活。
-- 时间统一取数据库 NOW()。
-- 参数：$1=execution_id, $2=worker_id, $3=fencing_token, $4=ttl_seconds
-- （续租按 execution_id 主键定位；token 校验保证只有当前持有者能续）
UPDATE execution_leases
SET expires_at = NOW() + make_interval(secs => $4::double precision),
    renewed_at = NOW()
WHERE execution_id  = $1::uuid
  AND worker_id     = $2
  AND fencing_token = $3
  AND expires_at > NOW()
RETURNING execution_id, worker_id, fencing_token, acquired_at, expires_at;
