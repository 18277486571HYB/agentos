-- 按租户和版本 ID 查询 AgentVersion
-- 参数：$1=version_id, $2=tenant_id
SELECT id, agent_id, tenant_id, version_number, instructions, model_config,
       tool_names, skill_names, published, created_at
FROM agent_versions
WHERE id = $1
  AND tenant_id = $2;
