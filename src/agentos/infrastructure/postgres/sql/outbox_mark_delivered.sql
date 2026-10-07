-- 按领取租约确认 Outbox 消息已发布。
-- 参数：$1=delivered_at, $2=id, $3=lease_owner, $4=lease_token
UPDATE outbox
SET delivered_at = $1,
    lease_owner = NULL,
    lease_token = NULL,
    lease_expires_at = NULL,
    last_error = NULL
WHERE id = $2
  AND lease_owner = $3
  AND lease_token = $4
  AND delivered_at IS NULL
  AND failed_at IS NULL;
