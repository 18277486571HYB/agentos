-- 按名称列表批量查询 ACTIVE 工具（每个名称取最新版本）
-- 用于推理前加载 AgentVersion 绑定的工具 schema
-- 参数：$1=name[], $2=tenant_id
SELECT DISTINCT ON (name) id, tenant_id, name, display_name, description, version,
       status, risk_level, input_schema, output_schema, schema_version,
       runtime_endpoint, metadata, created_at, updated_at
FROM tool_registry
WHERE name = ANY($1)
  AND tenant_id IN ($2, '__platform__')
  AND status = 'active'
ORDER BY name, version DESC;
