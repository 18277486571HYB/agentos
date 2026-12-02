-- 批量写入数据范围副本的主体行（替换快照的第二步）
-- 参数：$1=tenant_id, $2=system_code, $3=snapshot_version, $4=subjects::jsonb
INSERT INTO authorization_snapshot_subjects (
    tenant_id, system_code, user_id, dept_id, unrestricted, include_self, snapshot_version
)
SELECT $1, $2, item.user_id, item.dept_id, item.unrestricted, item.include_self, $3
FROM jsonb_to_recordset($4::jsonb) AS item(
    user_id text, dept_id text, unrestricted boolean, include_self boolean, dept_ids text[]
);
