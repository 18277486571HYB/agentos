-- 批量写入本次快照的授权行（替换快照的第二步）
-- 参数：$1=tenant_id, $2=system_code, $3=snapshot_version, $4=grants::jsonb
INSERT INTO authorization_snapshot_grants (
    tenant_id, system_code, user_id, permission_code, snapshot_version
)
SELECT $1, $2, item.user_id, item.permission_code, $3
FROM jsonb_to_recordset($4::jsonb) AS item(user_id text, permission_code text);
