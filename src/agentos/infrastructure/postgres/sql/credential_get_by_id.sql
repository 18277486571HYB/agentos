-- 按 ID 与租户查询加密凭证。
-- 参数：$1=id, $2=tenant_id
SELECT id, tenant_id, name, description, allowed_hosts, injection_mode,
       header_name, ciphertext, nonce, wrapped_dek, dek_nonce,
       key_version, status, created_by, created_at, updated_at
FROM tenant_credentials
WHERE id = $1
  AND tenant_id = $2;
