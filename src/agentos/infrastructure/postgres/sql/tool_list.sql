-- 管理端工具列表：租户工具 + 平台内置工具，叠加租户级下线覆盖，可按来源/状态过滤
-- 参数：$1=tenant_id, $2=origin（NULL 表示不过滤）, $3=status（NULL 表示不过滤）, $4=limit, $5=offset
--
-- 可见性：租户自己的行 + 平台内置行。平台行若命中本租户的覆盖（tool_tenant_overrides），
-- 展示为 disabled——覆盖只影响本租户，不会波及共享行与其它租户。
-- 归属租户：工具列表里展示的 owner 仍是真实行归属（平台行为 __platform__）。
WITH visible AS (
    SELECT t.id, t.tenant_id, t.name, t.display_name, t.description, t.version,
           CASE WHEN o.tool_id IS NULL THEN t.status ELSE 'disabled' END AS status,
           t.risk_level, t.origin, t.input_schema, t.output_schema, t.schema_version,
           t.runtime_endpoint, t.metadata, t.created_at, t.updated_at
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
ORDER BY origin, name
LIMIT $4 OFFSET $5;
