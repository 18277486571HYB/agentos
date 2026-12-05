-- 按名称查询工具（任意状态，取最新版本）
-- 用途：bootstrap 同步内置工具时判断「是否已存在」，不能只看 ACTIVE——
--       否则租户下线内置工具后会被当成不存在而重新创建，下线决定被撤销。
-- 参数：$1=name, $2=tenant_id
SELECT id, tenant_id, name, display_name, description, version, status,
       risk_level, origin, input_schema, output_schema, schema_version,
       runtime_endpoint, metadata, execution_policy, execution_mode, timeout_seconds, created_at, updated_at
FROM tool_registry
WHERE name = $1
  AND tenant_id = $2
ORDER BY version DESC
LIMIT 1;
