-- 按租户与名称查询加密凭证。
-- 参数：$1=tenant_id, $2=name
SELECT id, tenant_id, name, description, allowed_hosts, injection_mode,
       header_name, ciphertext, nonce, wrapped_dek, dek_nonce,
       key_version, status, created_by, created_at, updated_at
FROM tenant_credentials
WHERE tenant_id = $1
  AND name = $2;
