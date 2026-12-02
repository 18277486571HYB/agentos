-- 查询某工具限定的角色编码；无行表示不限定角色（全租户可用）
-- 参数：$1=tenant_id, $2=tool_name
SELECT role_code
FROM os_tool_role_scope
WHERE tenant_id = $1
  AND tool_name = $2
ORDER BY role_code;
