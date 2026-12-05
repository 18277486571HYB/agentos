-- 工具关键词检索：在调用方给定的名称集合内做全文检索 + 子串兜底，不做语义检索。
-- 参数：$1=tenant_id, $2=names[]（可检索范围，已由调用方按授权收窄）,
--       $3=exclude[]（已注入的工具名）, $4=query（原始关键词）,
--       $5=like_pattern（已转义并加通配符的 ILIKE 模式）, $6=limit
--
-- 为什么同时用两套匹配：
--   1. to_tsvector/websearch_to_tsquery 用 'simple' 配置，正确处理英文/标识符词，
--      按词条命中并给出相关度排名。名称先做 ``translate(..., '.-_', '   ')`` 归一：
--      'simple' 分词器不拆 ``ops.list_events``（成 'ops.list' + 'events'），把
--      ``.``/``-``/``_`` 归一成空格后 ``list``、``events`` 才能独立命中；
--   2. 'simple' 不做中文分词，整段中文描述会成为一个词条，中文关键词基本命不中，
--      因此保留 ILIKE 子串匹配作为兜底（与工具列表的搜索口径一致）。
-- 排名：全文命中优先，其次按 ts_rank，最后按名称稳定排序。
-- 可见性：与 tool_list_by_names.sql 同一套口径——租户自己的行 + 平台内置行，
--       ACTIVE 且未被本租户下线覆盖；名称必须落在 $2 内，保证不会搜出范围外的工具。
WITH latest AS (
    SELECT DISTINCT ON (t.name)
           t.id, t.tenant_id, t.name, t.display_name, t.description,
           t.version, t.status, t.risk_level, t.origin,
           t.input_schema, t.output_schema, t.schema_version,
           t.runtime_endpoint, t.metadata, t.execution_policy,
       t.execution_mode, t.timeout_seconds, t.created_at, t.updated_at,
           to_tsvector('simple',
               translate(t.name, '.-_', '   ') || ' '
               || translate(t.display_name, '.-_', '   ') || ' '
               || t.description
           ) AS document
    FROM tool_registry t
    WHERE t.name = ANY($2)
      AND NOT (t.name = ANY($3::text[]))
      AND t.tenant_id IN ($1, '__platform__')
      AND t.status = 'active'
      AND NOT EXISTS (
          SELECT 1 FROM tool_tenant_overrides o
          WHERE o.tool_id = t.id AND o.tenant_id = $1
      )
    ORDER BY t.name, t.version DESC
)
SELECT id, tenant_id, name, display_name, description, version, status,
       risk_level, origin, input_schema, output_schema, schema_version,
       runtime_endpoint, metadata, created_at, updated_at
FROM latest
WHERE document @@ websearch_to_tsquery('simple', $4)
   OR name ILIKE $5 ESCAPE '\'
   OR display_name ILIKE $5 ESCAPE '\'
   OR description ILIKE $5 ESCAPE '\'
ORDER BY (document @@ websearch_to_tsquery('simple', $4)) DESC,
         ts_rank(document, websearch_to_tsquery('simple', $4)) DESC,
         name
LIMIT $6;
