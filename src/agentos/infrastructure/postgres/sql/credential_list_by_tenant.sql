-- 列出租户下的加密凭证（可选择是否包含已吊销）。
-- 参数：$1=tenant_id, $2=include_revoked
SELECT id, tenant_id, name, description, allowed_hosts, injection_mode,
       header_name, ciphertext, nonce, wrapped_dek, dek_nonce,
       key_version, status, created_by, created_at, updated_at
FROM tenant_credentials
WHERE tenant_id = $1
  AND ($2::boolean OR status = 'active')
ORDER BY updated_at DESC, name ASC;
