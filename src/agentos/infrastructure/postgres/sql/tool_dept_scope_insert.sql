-- 写入某工具的部门范围（替换的第二步，调用方负责事务）
-- 参数：$1=tenant_id, $2=tool_name, $3=dept_ids text[]
INSERT INTO os_tool_dept_scope (tenant_id, tool_name, dept_id)
SELECT $1, $2, d.dept_id
FROM unnest($3::text[]) AS d(dept_id);
