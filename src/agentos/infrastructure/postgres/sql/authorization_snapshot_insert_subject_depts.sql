-- 批量写入数据范围副本的部门行（替换快照的第三步）。
-- 与主体行分两条语句：asyncpg 带参数时一次只能执行一条语句，
-- 原子性由调用方的 UnitOfWork 事务保证，两条语句之间不会对外可见。
-- 参数：$1=tenant_id, $2=system_code, $3=snapshot_version, $4=subjects::jsonb
INSERT INTO authorization_snapshot_subject_depts (
    tenant_id, system_code, user_id, dept_id, snapshot_version
)
SELECT $1, $2, s.user_id, d.dept_id, $3
FROM jsonb_to_recordset($4::jsonb) AS s(user_id text, dept_ids text[])
CROSS JOIN LATERAL unnest(s.dept_ids) AS d(dept_id)
WHERE s.dept_ids IS NOT NULL;
