-- 平台管理：分页查询指定租户的事件（agent_events 按月分区表），按 occurred_at 降序
-- 参数：$1=tenant_id, $2=session_id（NULL=不过滤）, $3=event_type（NULL=不过滤）,
--       $4=since（NULL=不过滤，含边界）, $5=until（NULL=不过滤，含边界）,
--       $6=q（NULL=不过滤；对 payload 文本做 ILIKE 模糊匹配）, $7=limit, $8=offset
-- occurred_at 范围条件可让分区裁剪生效；payload_preview 在库端截断，避免大载荷出库
-- payload_size 让调用方在不取载荷正文的前提下判断哪条事件需要 get_event 细看
--
-- usage_* 列把 payload 里已有的计量字段提取出来，供日志列表直接显示
-- 「这条调用花了多少 / 执行了什么」。数值列用正则做安全转换：payload 由调用方
-- 写入，不能假设类型一定正确，非法值一律按 NULL 处理而不是让整页查询报错。
SELECT id, session_id, sequence, event_type, occurred_at,
       length(payload::text) AS payload_size,
       left(payload::text, 512) AS payload_preview,
       CASE WHEN payload->>'input_tokens' ~ '^[0-9]{1,18}$'
            THEN (payload->>'input_tokens')::bigint END            AS usage_input_tokens,
       CASE WHEN payload->>'output_tokens' ~ '^[0-9]{1,18}$'
            THEN (payload->>'output_tokens')::bigint END           AS usage_output_tokens,
       CASE WHEN payload->>'total_tokens' ~ '^[0-9]{1,18}$'
            THEN (payload->>'total_tokens')::bigint END            AS usage_total_tokens,
       CASE WHEN jsonb_typeof(payload->'cost_micro_usd') = 'number'
            THEN (payload->>'cost_micro_usd')::bigint END          AS usage_cost_micro_usd,
       payload->>'cost_status'                                     AS usage_cost_status,
       payload->>'model_id'                                        AS usage_model_id,
       payload->>'tool_name'                                       AS usage_tool_name,
       CASE WHEN event_type IN ('tool_error', 'tool_result')
            THEN COALESCE(payload->>'status', payload->>'error') END AS usage_tool_status,
       payload->>'operation_id'                                    AS usage_operation_id,
       payload->>'new_api_request_id'                              AS usage_request_id,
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
