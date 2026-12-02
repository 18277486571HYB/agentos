-- 分页列出当前账号可见的 Session，按 created_at 降序。
-- 可见性：本人创建的一律可见；其余要求会话所属账号的部门落在查看者的可见部门内；
-- 查看者不受限制时全部可见。没有授权副本的账号按「仅本人」兜底，绝不放宽到租户全量。
-- 参数：$1=tenant_id, $2=viewer_user_id, $3=unrestricted, $4=dept_ids text[],
--       $5=system_code, $6=limit, $7=offset
SELECT s.id, s.tenant_id, s.user_id, s.title, s.status, s.metadata, s.config,
       s.created_at, s.updated_at
FROM sessions s
WHERE s.tenant_id = $1
  AND (
      $3::boolean
      OR s.user_id = $2
      OR EXISTS (
          SELECT 1
          FROM authorization_snapshot_subjects owner
          JOIN authorization_snapshot_subject_depts owner_dept
            ON owner_dept.tenant_id = owner.tenant_id
           AND owner_dept.system_code = owner.system_code
           AND owner_dept.user_id = owner.user_id
           AND owner_dept.snapshot_version = owner.snapshot_version
          WHERE owner.tenant_id = s.tenant_id
            AND owner.system_code = $5
            AND owner.user_id = s.user_id
            AND owner_dept.dept_id = ANY($4::text[])
      )
  )
ORDER BY s.created_at DESC
LIMIT $6 OFFSET $7;
