-- 写入 Outbox 消息（与业务数据同事务）
-- idempotency_key UNIQUE 保证同一消息不重复写入。
-- 参数：$1=id, $2=topic, $3=payload, $4=idempotency_key, $5=tenant_id, $6=created_at
INSERT INTO outbox (id, topic, payload, idempotency_key, tenant_id, created_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (idempotency_key) DO NOTHING;
