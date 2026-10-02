-- 按 ID 查询工具
-- 参数：$1=id, $2=tenant_id
SELECT id, tenant_id, name, display_name, description, version, status,
       risk_level, input_schema, output_schema, schema_version,
       runtime_endpoint, metadata, created_at, updated_at
FROM tool_registry
WHERE id = $1
  AND tenant_id IN ($2, '__platform__');
