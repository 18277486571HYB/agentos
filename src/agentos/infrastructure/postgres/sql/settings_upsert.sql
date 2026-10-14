-- 新增或覆盖设置并自增版本；仅在版本匹配（或首次插入）时生效。
-- 参数：$1=tenant_id, $2=key, $3=value(jsonb), $4=updated_by
--      $5=expected_version（NULL 表示不做乐观并发校验）
-- 版本不匹配时不返回任何行，调用方据此判定并发冲突。
INSERT INTO agent_settings (tenant_id, key, value, version, updated_by, updated_at)
VALUES ($1, $2, $3::jsonb, 1, $4, NOW())
ON CONFLICT (tenant_id, key) DO UPDATE
    SET value      = EXCLUDED.value,
        version    = agent_settings.version + 1,
        updated_by = EXCLUDED.updated_by,
        updated_at = NOW()
WHERE $5::bigint IS NULL OR agent_settings.version = $5::bigint
RETURNING tenant_id, key, value, version, updated_by, updated_at;
