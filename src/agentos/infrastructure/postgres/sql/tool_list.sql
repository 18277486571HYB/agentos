-- 管理端工具列表：租户工具 + 平台内置工具，叠加租户级下线覆盖，可按来源/状态/关键字/插件过滤
-- 参数：$1=tenant_id, $2=origin（NULL 表示不过滤）, $3=status（NULL 表示不过滤）,
--       $4=q_pattern（已转义并加通配符的 ILIKE 模式，NULL 表示不搜索）,
--       $5=plugin（插件 manifest_name，NULL 表示不按插件过滤）, $6=limit, $7=offset
--
-- 可见性：租户自己的行 + 平台内置行。平台行若命中本租户的覆盖（tool_tenant_overrides），
-- 展示为 disabled——覆盖只影响本租户，不会波及共享行与其它租户。
-- 归属租户：工具列表里展示的 owner 仍是真实行归属（平台行为 __platform__）。
-- 搜索：name / display_name / description 三列不区分大小写匹配；模式由仓储层转义 % _ \，
--       避免用户输入的通配符被当成语法。
-- 插件过滤：工具与插件的归属关系存在 plugins.tools（工具名数组）里，按 manifest_name
--       匹配可见插件（本租户或平台）声明的工具；同时命中多行时 EXISTS 只需一条。
WITH visible AS (
    SELECT t.id, t.tenant_id, t.name, t.display_name, t.description, t.version,
           CASE WHEN o.tool_id IS NULL THEN t.status ELSE 'disabled' END AS status,
           t.risk_level, t.origin, t.input_schema, t.output_schema, t.schema_version,
           t.runtime_endpoint, t.metadata, t.execution_policy,
       t.execution_mode, t.timeout_seconds, t.created_at, t.updated_at
    FROM tool_registry t
    LEFT JOIN tool_tenant_overrides o
           ON o.tool_id = t.id AND o.tenant_id = $1
    WHERE t.tenant_id IN ($1, '__platform__')
)
SELECT id, tenant_id, name, display_name, description, version, status,
       risk_level, origin, input_schema, output_schema, schema_version,
       runtime_endpoint, metadata, created_at, updated_at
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
       ))
ORDER BY origin, name
LIMIT $6 OFFSET $7;
