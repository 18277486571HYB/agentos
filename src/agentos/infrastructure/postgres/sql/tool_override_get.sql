-- 查询本租户对某个工具的下线覆盖（存在即已下线）
-- 参数：$1=tenant_id, $2=tool_id
SELECT tool_id FROM tool_tenant_overrides
WHERE tenant_id = $1 AND tool_id = $2;
