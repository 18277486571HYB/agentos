-- 记录本租户对某个工具的下线覆盖（幂等）
-- 参数：$1=tenant_id, $2=tool_id
INSERT INTO tool_tenant_overrides (tenant_id, tool_id)
VALUES ($1, $2)
ON CONFLICT (tenant_id, tool_id) DO NOTHING;
