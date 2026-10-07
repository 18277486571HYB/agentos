-- 达到最大尝试次数后将 Outbox 消息置为数据库 DLQ 终态。
-- 参数：$1=failed_at, $2=failure_reason, $3=id, $4=lease_owner, $5=lease_token
UPDATE outbox
SET failed_at = $1,
    failure_reason = $2,
    last_error = $2,
    lease_owner = NULL,
    lease_token = NULL,
    lease_expires_at = NULL
WHERE id = $3
  AND lease_owner = $4
  AND lease_token = $5
  AND delivered_at IS NULL
  AND failed_at IS NULL;
