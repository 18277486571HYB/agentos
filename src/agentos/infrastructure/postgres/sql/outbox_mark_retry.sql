-- 发布失败时释放领取租约并安排下一次重试。
-- 参数：$1=next_attempt_at, $2=last_error, $3=id, $4=lease_owner, $5=lease_token
UPDATE outbox
SET next_attempt_at = $1,
    last_error = $2,
    lease_owner = NULL,
    lease_token = NULL,
    lease_expires_at = NULL
WHERE id = $3
  AND lease_owner = $4
  AND lease_token = $5
  AND delivered_at IS NULL
  AND failed_at IS NULL;
