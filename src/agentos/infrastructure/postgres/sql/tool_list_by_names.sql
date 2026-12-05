-- 按名称列表批量查询 ACTIVE 工具（每个名称取最新版本）
-- 用于推理前加载通用 Agent 配置允许的工具 schema；命中本租户下线覆盖的工具排除
-- 参数：$1=name[], $2=tenant_id
SELECT DISTINCT ON (t.name) t.id, t.tenant_id, t.name, t.display_name, t.description,
       t.version, t.status, t.risk_level, t.origin, t.input_schema, t.output_schema,
       t.schema_version, t.runtime_endpoint, t.metadata, t.execution_policy,
       t.execution_mode, t.timeout_seconds, t.created_at, t.updated_at
FROM tool_registry t
WHERE t.name = ANY($1)
  AND t.tenant_id IN ($2, '__platform__')
  AND t.status = 'active'
  AND NOT EXISTS (
      SELECT 1 FROM tool_tenant_overrides o
      WHERE o.tool_id = t.id AND o.tenant_id = $2
  )
ORDER BY t.name, t.version DESC;
