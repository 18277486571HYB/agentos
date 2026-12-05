-- 新增或更新 Skill（upsert）：冲突时以传入行为准覆盖可变字段。
-- content_hash / created_at / created_by 不可变：hash 是完整性锚点，
-- created_by 是审计事实，更新路径不覆盖它们。
-- 参数：$1=id, $2=tenant_id, $3=name, $4=display_name, $5=description,
--        $6=instructions, $7=tool_names text[], $8=version, $9=status,
--        $10=content_hash, $11=source, $12=metadata::jsonb,
--        $13=created_by, $14=created_at, $15=updated_at
INSERT INTO skills (
    id, tenant_id, name, display_name, description, instructions,
    tool_names, version, status, content_hash, source, metadata,
    created_by, created_at, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13, $14, $15)
ON CONFLICT (id) DO UPDATE
    SET status        = EXCLUDED.status,
        metadata      = EXCLUDED.metadata,
        updated_at    = EXCLUDED.updated_at,
        tool_names    = EXCLUDED.tool_names
WHERE skills.tenant_id = EXCLUDED.tenant_id
RETURNING id;
