-- 批量写入角色副本（替换快照的第二步）
-- 参数：$1=tenant_id, $2=system_code, $3=snapshot_version, $4=subjects::jsonb
INSERT INTO authorization_snapshot_subject_roles (
    tenant_id, system_code, user_id, role_code, snapshot_version
)
SELECT $1, $2, s.user_id, r.role_code, $3
FROM jsonb_to_recordset($4::jsonb) AS s(user_id text, role_codes text[])
CROSS JOIN LATERAL unnest(s.role_codes) AS r(role_code)
WHERE s.role_codes IS NOT NULL;
