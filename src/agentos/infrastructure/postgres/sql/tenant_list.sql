-- 列出全部租户（平台管理控制面用），按 created_at 降序
-- 注意：本查询不检索 dsn 列，租户列表响应绝不包含 DSN 等敏感信息
SELECT id, slug, name, status, created_at, updated_at
FROM tenants
ORDER BY created_at DESC;
