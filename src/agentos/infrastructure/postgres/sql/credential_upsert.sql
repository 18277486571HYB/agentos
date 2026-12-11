-- 新增或按 (tenant_id, name) 轮换租户加密凭证。
-- 参数：$1=id, $2=tenant_id, $3=name, $4=description, $5=allowed_hosts, $6=injection_mode,
--       $7=header_name, $8=ciphertext, $9=nonce, $10=wrapped_dek, $11=dek_nonce,
--       $12=key_version, $13=status, $14=created_by, $15=created_at, $16=updated_at
INSERT INTO tenant_credentials (
    id, tenant_id, name, description, allowed_hosts, injection_mode,
    header_name, ciphertext, nonce, wrapped_dek, dek_nonce,
    key_version, status, created_by, created_at, updated_at
)
VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10, $11,
    $12, $13, $14, $15, $16
)
ON CONFLICT (tenant_id, name) DO UPDATE
SET description    = EXCLUDED.description,
    allowed_hosts  = EXCLUDED.allowed_hosts,
    injection_mode = EXCLUDED.injection_mode,
    header_name    = EXCLUDED.header_name,
    ciphertext     = EXCLUDED.ciphertext,
    nonce          = EXCLUDED.nonce,
    wrapped_dek    = EXCLUDED.wrapped_dek,
    dek_nonce      = EXCLUDED.dek_nonce,
    key_version    = EXCLUDED.key_version,
    status         = EXCLUDED.status,
    updated_at     = EXCLUDED.updated_at
RETURNING id, tenant_id, name, description, allowed_hosts, injection_mode,
          header_name, ciphertext, nonce, wrapped_dek, dek_nonce,
          key_version, status, created_by, created_at, updated_at;
