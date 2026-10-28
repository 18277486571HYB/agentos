-- 列出授权行：按租户过滤，可选按用户、按工具名收窄
-- 参数：$1=tenant_id, $2=user_id（NULL 表示不过滤）, $3=tool_name（NULL 表示不过滤）
SELECT tenant_id, user_id, tool_name, granted_by, reason, created_at
FROM os_tool_grants
WHERE tenant_id = $1
  AND ($2::text IS NULL OR user_id = $2)
  AND ($3::text IS NULL OR tool_name = $3)
ORDER BY user_id, tool_name;
