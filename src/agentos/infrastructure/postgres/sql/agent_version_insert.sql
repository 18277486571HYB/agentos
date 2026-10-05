-- 新增或更新 AgentVersion（幂等 upsert；published=FALSE 的版本可被覆盖，
-- published=TRUE 后不再更新业务字段，仅允许更新 published 本身）
-- 参数：$1=id, $2=agent_id, $3=tenant_id, $4=version_number,
--       $5=instructions, $6=model_config, $7=tool_names, $8=skill_names,
--       $9=permission_policy, $10=memory_config, $11=runtime_policy,
--       $12=input_schema, $13=output_schema, $14=metadata, $15=published,
--       $16=status, $17=published_at, $18=created_at
INSERT INTO agent_versions (id, agent_id, tenant_id, version_number, instructions,
                             model_config, tool_names, skill_names, permission_policy,
                             memory_config, runtime_policy, input_schema, output_schema,
                             metadata, published, status, published_at, created_at)
VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9::jsonb, $10::jsonb, $11::jsonb,
        $12::jsonb, $13::jsonb, $14::jsonb, $15, $16, $17, $18)
ON CONFLICT (id) DO UPDATE
    SET instructions   = EXCLUDED.instructions,
        model_config   = EXCLUDED.model_config,
        tool_names     = EXCLUDED.tool_names,
        skill_names    = EXCLUDED.skill_names,
        permission_policy = EXCLUDED.permission_policy,
        memory_config = EXCLUDED.memory_config,
        runtime_policy = EXCLUDED.runtime_policy,
        input_schema = EXCLUDED.input_schema,
        output_schema = EXCLUDED.output_schema,
        metadata = EXCLUDED.metadata,
        published = EXCLUDED.published,
        status = EXCLUDED.status,
        published_at = EXCLUDED.published_at
RETURNING id, agent_id, tenant_id, version_number, instructions, model_config,
          tool_names, skill_names, permission_policy, memory_config, runtime_policy,
          input_schema, output_schema, metadata, published, status, published_at, created_at;
