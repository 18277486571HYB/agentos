-- 列出租户下的插件（含平台内置），可按状态过滤
-- 参数：$1=tenant_id, $2=status（NULL 表示不过滤）
SELECT id, tenant_id, manifest_name, display_name, version, description,
       tools, tool_definitions, required_permissions, entry_endpoint, manifest_hash,
       status, signed_by, metadata, created_at, updated_at
FROM plugins
WHERE tenant_id IN ($1, '__platform__')
  AND ($2::text IS NULL OR status = $2)
ORDER BY created_at DESC;
