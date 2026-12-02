-- OS 基座工具授权判定（默认拒绝）
-- 可用(tool, user) = ① ACTIVE ∧ ② 未被本租户下线 ∧ ③ 数据范围 ∧ ④ 角色范围
--   ③ = 工具未限定部门 ∨ 用户不受限制 ∨ 用户的可见部门与工具部门有交集
--   ④ = 工具未限定角色 ∨ 用户的角色与工具角色范围有交集
-- ③ 允许「数据范围不限」的用户通过（ALL 表示看得见全部部门数据）；
-- ④ 不设豁免：角色范围是显式的身份白名单，配了就必须持有其中之一。
-- 功能权限（权限码）不在这条 SQL 里：它由 permission_guard 与
-- runtime_tool_executor._assert_permission_snapshot 单独判定。
-- ③④ 的数据来源是 chat-auth 同步来的授权副本（subjects / subject_depts / subject_roles），
-- AgentOS 不自己重算角色、部门树与数据范围并集。
-- 每个工具名只判定最新 ACTIVE 版本，与 tool_list_by_names.sql 的选取口径保持一致。
-- 参数：$1=tenant_id, $2=user_id, $3=name[], $4=system_code
WITH latest AS (
    SELECT DISTINCT ON (t.name) t.id, t.name
    FROM tool_registry t
    WHERE t.name = ANY($3)
      AND t.tenant_id IN ($1, '__platform__')
      AND t.status = 'active'
      AND NOT EXISTS (
          SELECT 1 FROM tool_tenant_overrides o
          WHERE o.tool_id = t.id AND o.tenant_id = $1
      )
    ORDER BY t.name, t.version DESC
), current_scope AS (
    SELECT s.unrestricted
    FROM authorization_snapshot_subjects s
    WHERE s.tenant_id = $1
      AND s.system_code = $4
      AND s.user_id = $2
      AND s.snapshot_version = (
          SELECT version FROM authorization_snapshot_state
          WHERE tenant_id = $1 AND system_code = $4 AND status = 'READY'
      )
), ready_version AS (
    SELECT version FROM authorization_snapshot_state
    WHERE tenant_id = $1 AND system_code = $4 AND status = 'READY'
)
SELECT l.name
FROM latest l
WHERE (
      NOT EXISTS (
          SELECT 1 FROM os_tool_dept_scope d
          WHERE d.tenant_id = $1 AND d.tool_name = l.name
      )
      OR COALESCE((SELECT c.unrestricted FROM current_scope c), FALSE)
      OR EXISTS (
          SELECT 1
          FROM os_tool_dept_scope d
          JOIN authorization_snapshot_subject_depts sd
            ON sd.tenant_id = d.tenant_id
           AND sd.system_code = $4
           AND sd.user_id = $2
           AND sd.dept_id = d.dept_id
           AND sd.snapshot_version = (SELECT version FROM ready_version)
          WHERE d.tenant_id = $1 AND d.tool_name = l.name
      )
  )
  AND (
      NOT EXISTS (
          SELECT 1 FROM os_tool_role_scope rs
          WHERE rs.tenant_id = $1 AND rs.tool_name = l.name
      )
      OR EXISTS (
          SELECT 1
          FROM os_tool_role_scope rs
          JOIN authorization_snapshot_subject_roles sr
            ON sr.tenant_id = rs.tenant_id
           AND sr.system_code = $4
           AND sr.user_id = $2
           AND sr.role_code = rs.role_code
           AND sr.snapshot_version = (SELECT version FROM ready_version)
          WHERE rs.tenant_id = $1 AND rs.tool_name = l.name
      )
  )
ORDER BY l.name;
