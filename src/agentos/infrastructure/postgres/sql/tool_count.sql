-- 管理端工具列表总数（与 tool_list.sql 的可见性、覆盖与过滤条件完全一致）
-- 参数：$1=tenant_id, $2=origin（NULL 表示不过滤）, $3=status（NULL 表示不过滤）,
--       $4=q_pattern（已转义并加通配符的 ILIKE 模式，NULL 表示不搜索）,
--       $5=plugin（插件 manifest_name，NULL 表示不按插件过滤）
WITH visible AS (
    SELECT t.name, t.display_name, t.description, t.origin,
           CASE WHEN o.tool_id IS NULL THEN t.status ELSE 'disabled' END AS status
    FROM tool_registry t
    LEFT JOIN tool_tenant_overrides o
           ON o.tool_id = t.id AND o.tenant_id = $1
    WHERE t.tenant_id IN ($1, '__platform__')
)
SELECT COUNT(*)
FROM visible
WHERE ($2::text IS NULL OR origin = $2)
  AND ($3::text IS NULL OR status = $3)
  AND ($4::text IS NULL
       OR name ILIKE $4 ESCAPE '\'
       OR display_name ILIKE $4 ESCAPE '\'
       OR description ILIKE $4 ESCAPE '\')
  AND ($5::text IS NULL
       OR EXISTS (
           SELECT 1 FROM plugins p
           WHERE p.manifest_name = $5
             AND p.tenant_id IN ($1, '__platform__')
             AND visible.name = ANY (p.tools)
       ));
