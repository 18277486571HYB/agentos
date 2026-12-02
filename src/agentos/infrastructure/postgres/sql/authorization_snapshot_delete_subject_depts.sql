-- 删除该租户在该系统下的旧数据范围部门行（替换快照的第一步）
-- 参数：$1=tenant_id, $2=system_code
DELETE FROM authorization_snapshot_subject_depts
WHERE tenant_id = $1
  AND system_code = $2;
