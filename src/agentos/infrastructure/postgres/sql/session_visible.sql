-- 判断查看者是否可以看到指定 Session（单条，按主键）。
-- 规则与 session_list.sql 完全一致：本人创建的可见；其余要求会话所属账号的部门
-- 落在查看者的可见部门内；查看者不受限制时全部可见。没有授权副本时只会命中
-- 「本人」分支，因此不会因为副本缺失而放宽。
-- 参数：$1=session_id, $2=tenant_id, $3=viewer_user_id, $4=unrestricted,
--       $5=dept_ids text[], $6=system_code
SELECT EXISTS (
    SELECT 1
    FROM sessions s
    WHERE s.id = $1
      AND s.tenant_id = $2
      AND (
          $4::boolean
          OR s.user_id = $3
          OR EXISTS (
              SELECT 1
              FROM authorization_snapshot_subjects owner
              JOIN authorization_snapshot_subject_depts owner_dept
                ON owner_dept.tenant_id = owner.tenant_id
               AND owner_dept.system_code = owner.system_code
               AND owner_dept.user_id = owner.user_id
               AND owner_dept.snapshot_version = owner.snapshot_version
              WHERE owner.tenant_id = s.tenant_id
                AND owner.system_code = $6
                AND owner.user_id = s.user_id
                AND owner_dept.dept_id = ANY($5::text[])
          )
      )
) AS visible;
