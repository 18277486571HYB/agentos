-- 读取单个设置（含版本，供乐观并发校验使用）
-- 参数：$1=tenant_id, $2=key
SELECT tenant_id, key, value, version, updated_by, updated_at
FROM agent_settings
WHERE tenant_id = $1 AND key = $2;
