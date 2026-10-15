-- 幂等键保留清理:分批删除保留窗口之前的键。
-- 表无代理 id 列,按主键定位批内行,避免长事务大 DELETE。
-- 参数:$1=retention_days,$2=batch_size
WITH expired AS (
    SELECT tenant_id, correlation_id, category
    FROM usage_idempotency_keys
    WHERE created_at < now() - make_interval(secs => $1 * 86400.0)
    LIMIT $2
)
DELETE FROM usage_idempotency_keys k
USING expired e
WHERE k.tenant_id = e.tenant_id
  AND k.correlation_id = e.correlation_id
  AND k.category = e.category;
