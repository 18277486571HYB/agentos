-- 按 manifest_name + version + tenant_id 查询（上传去重用）
-- 参数：$1=manifest_name, $2=version, $3=tenant_id
SELECT id, tenant_id, manifest_name, display_name, version, description,
       tools, tool_definitions, required_permissions, entry_endpoint, manifest_hash,
       status, signed_by, metadata, created_at, updated_at
FROM plugins
WHERE manifest_name = $1
  AND version = $2
  AND tenant_id IN ($3, '__platform__')
LIMIT 1;
