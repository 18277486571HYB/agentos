-- 解除本租户对某个工具的下线覆盖（恢复可调用）
-- 参数：$1=tenant_id, $2=tool_id
DELETE FROM tool_tenant_overrides
WHERE tenant_id = $1 AND tool_id = $2;
