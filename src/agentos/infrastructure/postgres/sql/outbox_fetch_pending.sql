-- 获取一批未投递的 outbox 消息，按 created_at 升序（先进先出）
-- 参数：$1=limit
SELECT id, topic, payload, idempotency_key, tenant_id, created_at
FROM outbox
WHERE delivered_at IS NULL
ORDER BY created_at ASC
LIMIT $1;
