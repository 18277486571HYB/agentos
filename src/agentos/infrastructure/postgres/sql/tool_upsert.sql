-- 新增或更新工具（upsert），冲突时更新除 tenant_id/name/created_at/visibility 以外的字段
-- visibility 刻意不参与 DO UPDATE：内置/平台插件的 bootstrap 重同步会反复走这里，
-- 若一并覆盖，管理员把工具设为 internal 的决定会被下次启动静默撤销。改可见性走
-- tool_visibility_set.sql。
-- 参数：$1=id, $2=tenant_id, $3=name, $4=display_name, $5=description, $6=version,
--        $7=status, $8=risk_level, $9=input_schema::jsonb, $10=output_schema::jsonb,
--        $11=schema_version, $12=runtime_endpoint, $13=metadata::jsonb,
--        $14=created_at, $15=updated_at, $16=origin, $17=visibility
INSERT INTO tool_registry (
    id, tenant_id, name, display_name, description, version,
    status, risk_level, input_schema, output_schema, schema_version,
    runtime_endpoint, metadata, created_at, updated_at, origin, visibility
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb, $10::jsonb, $11, $12, $13::jsonb, $14, $15, $16, $17)
ON CONFLICT (id) DO UPDATE
    SET display_name     = EXCLUDED.display_name,
        description      = EXCLUDED.description,
        status           = EXCLUDED.status,
        risk_level       = EXCLUDED.risk_level,
        input_schema     = EXCLUDED.input_schema,
        output_schema    = EXCLUDED.output_schema,
        schema_version   = EXCLUDED.schema_version,
        runtime_endpoint = EXCLUDED.runtime_endpoint,
        metadata         = EXCLUDED.metadata,
        updated_at       = EXCLUDED.updated_at,
        origin           = EXCLUDED.origin
RETURNING id;
