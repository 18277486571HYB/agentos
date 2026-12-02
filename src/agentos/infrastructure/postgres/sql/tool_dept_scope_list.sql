-- 查询某工具限定的部门集合；无行表示不限定部门（全租户可用）
-- 参数：$1=tenant_id, $2=tool_name
SELECT dept_id
FROM os_tool_dept_scope
WHERE tenant_id = $1
  AND tool_name = $2
ORDER BY dept_id;
