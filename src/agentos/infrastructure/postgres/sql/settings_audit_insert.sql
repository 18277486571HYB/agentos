-- 追加一条设置变更审计（append-only，永不修改或删除）
-- 参数：$1=tenant_id, $2=key, $3=old_value(jsonb，可空), $4=new_value(jsonb),
--      $5=actor, $6=version（变更后的版本）
INSERT INTO agent_settings_audit (tenant_id, key, old_value, new_value, actor, version)
VALUES ($1, $2, $3::jsonb, $4::jsonb, $5, $6)
RETURNING id, tenant_id, key, old_value, new_value, actor, version, changed_at;
