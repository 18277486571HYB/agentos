-- 认领计费幂等键:同一 (tenant_id, correlation_id, category) 只有第一次插入
-- 返回行;重复(任务重试/恢复)返回空集,调用方据此跳过事实写入,不重复计数。
-- 必须与事实写入在同一事务内执行。
-- 参数:$1=tenant_id, $2=correlation_id, $3=category
INSERT INTO usage_idempotency_keys (tenant_id, correlation_id, category)
VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING
RETURNING tenant_id;
