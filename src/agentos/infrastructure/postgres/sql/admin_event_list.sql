-- 平台管理：分页查询指定租户的事件（agent_events 按月分区表），按 occurred_at 降序
-- 参数：$1=tenant_id, $2=session_id（NULL=不过滤）, $3=event_type（NULL=不过滤）,
--       $4=since（NULL=不过滤，含边界）, $5=until（NULL=不过滤，含边界）,
--       $6=q（NULL=不过滤；对 payload 文本做 ILIKE 模糊匹配）, $7=limit, $8=offset
-- occurred_at 范围条件可让分区裁剪生效；payload_preview 在库端截断，避免大载荷出库
-- payload_size 让调用方在不取载荷正文的前提下判断哪条事件需要 get_event 细看
SELECT id, session_id, sequence, event_type, occurred_at,
       length(payload::text) AS payload_size,
       left(payload::text, 512) AS payload_preview,
       count(*) OVER ()::bigint AS total_count
FROM agent_events
WHERE tenant_id = $1
  AND ($2::uuid IS NULL OR session_id = $2)
  AND ($3::text IS NULL OR event_type = $3)
  AND ($4::timestamptz IS NULL OR occurred_at >= $4)
  AND ($5::timestamptz IS NULL OR occurred_at <= $5)
  AND ($6::text IS NULL OR payload::text ILIKE '%' || $6 || '%')
ORDER BY occurred_at DESC, sequence DESC
LIMIT $7 OFFSET $8;
