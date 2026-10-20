-- 新增或更新插件（upsert），冲突时更新状态和 metadata
-- 参数：$1=id, $2=tenant_id, $3=manifest_name, $4=display_name, $5=version,
--        $6=description, $7=tools text[], $8=required_scopes text[],
--        $9=entry_endpoint, $10=manifest_hash, $11=status, $12=signed_by,
--        $13=metadata::jsonb, $14=created_at, $15=updated_at,
--        $16=tool_definitions::jsonb
INSERT INTO plugins (
    id, tenant_id, manifest_name, display_name, version, description,
    tools, required_scopes, entry_endpoint, manifest_hash,
    status, signed_by, metadata, created_at, updated_at, tool_definitions
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13::jsonb, $14, $15, $16::jsonb)
ON CONFLICT (id) DO UPDATE
    SET status       = EXCLUDED.status,
        signed_by    = EXCLUDED.signed_by,
        metadata     = EXCLUDED.metadata,
        updated_at   = EXCLUDED.updated_at,
        tool_definitions = EXCLUDED.tool_definitions
RETURNING id;
