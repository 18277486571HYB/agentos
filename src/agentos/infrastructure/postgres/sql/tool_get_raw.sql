-- 按 ID 查询工具的原始行（不叠加租户下线覆盖）
-- 用途：上下线判断必须依据真实 status，否则「已覆盖为 disabled」会被当成行本身的
--       状态，进而无法判断该覆盖是否已存在。数据库行状态只有平台/插件能改。
-- 参数：$1=id, $2=tenant_id
SELECT id, tenant_id, name, display_name, description, version, status,
       risk_level, origin, input_schema, output_schema, schema_version,
       runtime_endpoint, metadata, execution_policy, execution_mode, timeout_seconds, created_at, updated_at
FROM tool_registry
WHERE id = $1
  AND tenant_id IN ($2, '__platform__');
