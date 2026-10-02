-- 新增或更新 AgentVersion（幂等 upsert；published=FALSE 的版本可被覆盖，
-- published=TRUE 后不再更新业务字段，仅允许更新 published 本身）
-- 参数：$1=id, $2=agent_id, $3=tenant_id, $4=version_number,
--       $5=instructions, $6=model_config, $7=tool_names, $8=skill_names,
--       $9=published, $10=created_at
INSERT INTO agent_versions (id, agent_id, tenant_id, version_number, instructions,
                             model_config, tool_names, skill_names, published, created_at)
VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10)
ON CONFLICT (id) DO UPDATE
    SET instructions   = EXCLUDED.instructions,
        model_config   = EXCLUDED.model_config,
        tool_names     = EXCLUDED.tool_names,
        skill_names    = EXCLUDED.skill_names,
        published      = EXCLUDED.published
RETURNING id, agent_id, tenant_id, version_number, instructions, model_config,
          tool_names, skill_names, published, created_at;
