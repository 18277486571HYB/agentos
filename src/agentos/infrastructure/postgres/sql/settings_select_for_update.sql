-- 在当前事务中锁定并读取单个设置，供写路径取旧值与当前版本
-- 参数：$1=tenant_id, $2=key
SELECT tenant_id, key, value, version, updated_by, updated_at
FROM agent_settings
WHERE tenant_id = $1 AND key = $2
FOR UPDATE;
