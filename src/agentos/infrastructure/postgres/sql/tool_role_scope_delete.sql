-- 清空某工具的角色范围（替换的第一步，调用方负责事务）
-- 参数：$1=tenant_id, $2=tool_name
DELETE FROM os_tool_role_scope
WHERE tenant_id = $1
  AND tool_name = $2;
