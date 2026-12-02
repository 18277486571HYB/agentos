-- 按 ID 查询插件（含平台内置插件）
-- 参数：$1=id, $2=tenant_id
SELECT id, tenant_id, manifest_name, display_name, version, description,
       tools, tool_definitions, required_permissions, entry_endpoint, manifest_hash,
       status, signed_by, metadata, created_at, updated_at
FROM plugins
WHERE id = $1
  AND tenant_id IN ($2, '__platform__');
