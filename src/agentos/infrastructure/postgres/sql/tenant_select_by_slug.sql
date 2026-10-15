-- 按 slug 查询租户
-- 参数：$1=slug
SELECT id, slug, name, status, dsn, created_at, updated_at
FROM tenants
WHERE slug = $1;
