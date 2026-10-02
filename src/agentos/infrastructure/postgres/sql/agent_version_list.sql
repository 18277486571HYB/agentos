-- 列出 Agent 所有版本，按 version_number 升序
-- 参数：$1=agent_id, $2=tenant_id
SELECT id, agent_id, tenant_id, version_number, instructions, model_config,
       tool_names, skill_names, published, created_at
FROM agent_versions
WHERE agent_id = $1
  AND tenant_id = $2
ORDER BY version_number ASC;
