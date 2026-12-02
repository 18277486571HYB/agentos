-- 写入某工具的角色范围（替换的第二步，调用方负责事务）
-- 参数：$1=tenant_id, $2=tool_name, $3=role_codes text[]
INSERT INTO os_tool_role_scope (tenant_id, tool_name, role_code)
SELECT $1, $2, r.role_code
FROM unnest($3::text[]) AS r(role_code);
