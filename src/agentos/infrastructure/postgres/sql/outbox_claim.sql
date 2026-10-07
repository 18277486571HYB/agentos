-- 原子领取可投递 Outbox 消息；领取后立即提交事务，再执行外部发布。
-- 参数：$1=limit, $2=lease_owner, $3=lease_token, $4=now, $5=lease_expires_at
WITH picked AS (
    SELECT id
    FROM outbox
    WHERE delivered_at IS NULL
      AND failed_at IS NULL
      AND next_attempt_at <= $4
      AND (lease_expires_at IS NULL OR lease_expires_at <= $4)
    ORDER BY created_at ASC, id ASC
    FOR UPDATE SKIP LOCKED
    LIMIT $1
)
UPDATE outbox AS o
SET lease_owner = $2,
    lease_token = $3,
    lease_expires_at = $5,
    attempt_count = o.attempt_count + 1
FROM picked
WHERE o.id = picked.id
RETURNING o.id, o.topic, o.payload, o.idempotency_key, o.tenant_id,
          o.created_at, o.attempt_count;
