-- 列出租户下的 Agent，可选按状态过滤，按 created_at 降序
-- 参数：$1=tenant_id, $2=status（NULL 时返回全部）
SELECT id, tenant_id, name, slug, description, status, created_at, updated_at, default_for
FROM agents
WHERE tenant_id = $1
  AND ($2::text IS NULL OR status = $2)
ORDER BY created_at DESC;
