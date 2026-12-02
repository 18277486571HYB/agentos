-- 读取某租户在当前 READY 版本下的全部数据范围副本。
-- 用途：进程重启后回填进程内缓存，避免后续每次请求都走「未命中查库」。
-- 参数：$1=tenant_id, $2=system_code
SELECT s.user_id, s.dept_id, s.unrestricted, s.include_self,
       COALESCE(array_agg(d.dept_id) FILTER (WHERE d.dept_id IS NOT NULL), '{}') AS dept_ids,
       COALESCE((
           SELECT array_agg(r.role_code ORDER BY r.role_code)
           FROM authorization_snapshot_subject_roles r
           WHERE r.tenant_id = s.tenant_id
             AND r.system_code = s.system_code
             AND r.user_id = s.user_id
             AND r.snapshot_version = s.snapshot_version
       ), '{}') AS role_codes
FROM authorization_snapshot_subjects s
LEFT JOIN authorization_snapshot_subject_depts d
       ON d.tenant_id = s.tenant_id
      AND d.system_code = s.system_code
      AND d.user_id = s.user_id
      AND d.snapshot_version = s.snapshot_version
WHERE s.tenant_id = $1
  AND s.system_code = $2
  AND s.snapshot_version = (
      SELECT version FROM authorization_snapshot_state
      WHERE tenant_id = $1 AND system_code = $2 AND status = 'READY'
  )
GROUP BY s.user_id, s.dept_id, s.unrestricted, s.include_self,
         s.tenant_id, s.system_code, s.snapshot_version;
