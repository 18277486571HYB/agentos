-- 租户的显式设置（不含平台默认 tenant_id='*'）
-- 参数：$1=tenant_id
SELECT tenant_id, key, value, version, updated_by, updated_at
FROM agent_settings
WHERE tenant_id = $1
ORDER BY key;
