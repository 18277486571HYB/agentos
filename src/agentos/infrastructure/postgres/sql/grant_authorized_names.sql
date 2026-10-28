-- OS 基座工具授权判定（默认拒绝）
-- 可用(tool, user) = ① ACTIVE ∧ ② 未被本租户下线 ∧ (③ visibility='public' ∨ ④ 存在授权行)
-- 每个工具名只判定最新 ACTIVE 版本，与 tool_list_by_names.sql 的选取口径保持一致。
-- 参数：$1=tenant_id, $2=user_id, $3=name[]
WITH latest AS (
    SELECT DISTINCT ON (t.name) t.id, t.name, t.visibility
    FROM tool_registry t
    WHERE t.name = ANY($3)
      AND t.tenant_id IN ($1, '__platform__')
      AND t.status = 'active'
      AND NOT EXISTS (
          SELECT 1 FROM tool_tenant_overrides o
          WHERE o.tool_id = t.id AND o.tenant_id = $1
      )
    ORDER BY t.name, t.version DESC
)
SELECT l.name
FROM latest l
WHERE l.visibility = 'public'
   OR EXISTS (
       SELECT 1 FROM os_tool_grants g
       WHERE g.tenant_id = $1
         AND g.user_id = $2
         AND g.tool_name = l.name
   )
ORDER BY l.name;
