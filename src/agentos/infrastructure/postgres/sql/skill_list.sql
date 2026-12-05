-- 列出租户下（含平台 __platform__）的 Skill，可按状态与名称集合过滤
-- 参数：$1=tenant_id, $2=status（NULL 不过滤）, $3=names text[]（NULL 不过滤）
SELECT id, tenant_id, name, display_name, description, instructions,
       tool_names, version, status, content_hash, source, metadata,
       created_by, created_at, updated_at
FROM skills
WHERE tenant_id IN ($1, '__platform__')
  AND ($2::text IS NULL OR status = $2)
  AND ($3::text[] IS NULL OR name = ANY($3))
ORDER BY created_at DESC;
