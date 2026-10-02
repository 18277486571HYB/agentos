-- 查询指定租户下按名称查找最新 ACTIVE 版本的工具
-- 平台内置工具（tenant_id='__platform__'）对所有租户可见
-- 参数：$1=name, $2=tenant_id
SELECT id, tenant_id, name, display_name, description, version, status,
       risk_level, input_schema, output_schema, schema_version,
       runtime_endpoint, metadata, created_at, updated_at
FROM tool_registry
WHERE name = $1
  AND tenant_id IN ($2, '__platform__')
  AND status = 'active'
ORDER BY version DESC
LIMIT 1;
