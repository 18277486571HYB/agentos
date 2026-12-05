-- 按 ID 查询工具（叠加本租户的下线覆盖）
-- 参数：$1=id, $2=tenant_id
SELECT t.id, t.tenant_id, t.name, t.display_name, t.description, t.version,
       CASE WHEN o.tool_id IS NULL THEN t.status ELSE 'disabled' END AS status,
       t.risk_level, t.origin, t.input_schema, t.output_schema, t.schema_version,
       t.runtime_endpoint, t.metadata, t.execution_policy,
       t.execution_mode, t.timeout_seconds, t.created_at, t.updated_at
FROM tool_registry t
LEFT JOIN tool_tenant_overrides o
       ON o.tool_id = t.id AND o.tenant_id = $2
WHERE t.id = $1
  AND t.tenant_id IN ($2, '__platform__');
