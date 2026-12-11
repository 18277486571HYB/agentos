-- 吊销租户加密凭证。
-- 参数：$1=id, $2=tenant_id, $3=updated_at
UPDATE tenant_credentials
SET status = 'revoked',
    updated_at = $3
WHERE id = $1
  AND tenant_id = $2
  AND status = 'active';
