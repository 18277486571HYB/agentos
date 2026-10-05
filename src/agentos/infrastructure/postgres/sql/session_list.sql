-- 分页列出租户下的 Session，按 created_at 降序
-- 参数：$1=tenant_id, $2=limit, $3=offset
SELECT id, tenant_id, user_id, title, status, metadata, config,
       created_at, updated_at
FROM sessions
WHERE tenant_id = $1
ORDER BY created_at DESC
LIMIT $2 OFFSET $3;
