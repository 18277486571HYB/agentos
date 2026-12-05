-- 查询指定租户下按名称查找最新 ACTIVE 版本的工具
-- 平台内置工具（tenant_id='__platform__'）对所有租户可见，但若命中本租户的
-- 下线覆盖则视为不可调用（覆盖只影响本租户）
-- 参数：$1=name, $2=tenant_id
SELECT t.id, t.tenant_id, t.name, t.display_name, t.description, t.version,
       t.status, t.risk_level, t.origin, t.input_schema, t.output_schema, t.schema_version,
       t.runtime_endpoint, t.metadata, t.execution_policy,
       t.execution_mode, t.timeout_seconds, t.created_at, t.updated_at
FROM tool_registry t
WHERE t.name = $1
  AND t.tenant_id IN ($2, '__platform__')
  AND t.status = 'active'
  AND NOT EXISTS (
      SELECT 1 FROM tool_tenant_overrides o
      WHERE o.tool_id = t.id AND o.tenant_id = $2
  )
ORDER BY t.version DESC
LIMIT 1;
