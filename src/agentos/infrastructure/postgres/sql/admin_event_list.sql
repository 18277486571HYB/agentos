-- 平台管理：分页查询指定租户的事件（agent_events 按月分区表），按 occurred_at 降序
-- 参数：$1=tenant_id, $2=session_id（NULL=不过滤）, $3=event_type（NULL=不过滤）,
--       $4=since（NULL=不过滤，含边界）, $5=until（NULL=不过滤，含边界）,
--       $6=q（NULL=不过滤；对 payload 文本做 ILIKE 模糊匹配）, $7=limit, $8=offset,
--       $9=task_id（NULL=不过滤；按任务精确追踪整条调用链路）
--
-- 列表需要回答三件事，因此除了 payload 预览还提取三类结构化信息：
--   1. 这条事件属于哪个请求、该请求最终成功还是失败 → LEFT JOIN tasks 取状态；
--   2. 这条调用花了多少 → usage_* 列（token / 费用 / 模型）；
--   3. 工具调用了什么、返回什么 → tool_* 列（参数在 model_response 的 tool_calls 里，
--      结果在 tool_result 的 output 里）。
--
-- occurred_at 范围条件可让分区裁剪生效；payload 正文仍不出库，只有必要的
-- 短字段与截断后的输出。数值列用正则做安全转换：payload 由调用方写入，
-- 不能假设类型一定正确，非法值一律按 NULL 处理而不是让整页查询报错。
SELECT
    e.id,
    e.session_id,
    e.task_id,
    e.sequence,
    e.event_type,
    e.occurred_at,
    length(e.payload::text) AS payload_size,
    left(e.payload::text, 512) AS payload_preview,
    t.status                AS task_status,
    t.error_message         AS task_error,
    -- 用量事实
    CASE WHEN e.payload->>'input_tokens' ~ '^[0-9]{1,18}$'
         THEN (e.payload->>'input_tokens')::bigint END             AS usage_input_tokens,
    CASE WHEN e.payload->>'output_tokens' ~ '^[0-9]{1,18}$'
         THEN (e.payload->>'output_tokens')::bigint END            AS usage_output_tokens,
    CASE WHEN e.payload->>'total_tokens' ~ '^[0-9]{1,18}$'
         THEN (e.payload->>'total_tokens')::bigint END             AS usage_total_tokens,
    CASE WHEN jsonb_typeof(e.payload->'cost_micro_usd') = 'number'
         THEN (e.payload->>'cost_micro_usd')::bigint END           AS usage_cost_micro_usd,
    e.payload->>'cost_status'                                      AS usage_cost_status,
    e.payload->>'model_id'                                         AS usage_model_id,
    e.payload->>'new_api_request_id'                               AS usage_request_id,
    -- 工具执行事实
    e.payload->>'tool_name'                                        AS usage_tool_name,
    e.payload->>'operation_id'                                     AS usage_operation_id,
    e.payload->>'tool_call_id'                                     AS tool_call_id,
    CASE WHEN e.payload->>'tool_call_index' ~ '^[0-9]{1,6}$'
         THEN (e.payload->>'tool_call_index')::int END             AS tool_call_index,
    -- tool_result 表示工具已成功返回（副作用已确认）；tool_error 表示失败或结果未知，
    -- payload 里没有显式 status 时用错误类型兜底。其余事件没有工具执行状态。
    CASE WHEN e.event_type = 'tool_result' THEN 'success'
         WHEN e.event_type = 'tool_error'
              THEN COALESCE(
                       NULLIF(e.payload->>'status', ''),
                       NULLIF(e.payload->>'error', ''),
                       'error'
                   )
    END                                                            AS tool_status,
    -- 工具参数只存在于 model_response 的 tool_calls 数组里；展开成
    -- [{id, name, arguments}] 供列表直接展示「调用了什么、传了什么」。
    CASE WHEN jsonb_typeof(e.payload->'tool_calls') = 'array' THEN (
        SELECT jsonb_agg(
                   jsonb_build_object(
                       'id', item->>'id',
                       'name', item->>'name',
                       'arguments', item->>'arguments_json'
                   )
                   ORDER BY ordinal
               )
          FROM jsonb_array_elements(e.payload->'tool_calls') WITH ORDINALITY AS x(item, ordinal)
    ) END                                                          AS tool_calls,
    left(e.payload->>'output', 800)                                AS tool_output,
    left(e.payload->>'error', 300)                                 AS tool_error,
    -- 该工具在本次请求（同一 task）里的第几次调用：1 表示第一次。
    -- 非工具事件不参与编号；同一工具被反复调用时，列表能直接看出「第 2 次」。
    CASE WHEN e.event_type IN ('tool_result', 'tool_error')
         THEN row_number() OVER (
                       PARTITION BY e.task_id, e.payload->>'tool_name'
                       ORDER BY e.occurred_at, e.sequence
                  )
    END                                                            AS tool_call_ordinal,
    count(*) OVER ()::bigint                                       AS total_count
FROM agent_events e
LEFT JOIN tasks t
       ON t.id = e.task_id
      AND t.tenant_id = e.tenant_id
WHERE e.tenant_id = $1
  AND ($2::uuid IS NULL OR e.session_id = $2)
  AND ($3::text IS NULL OR e.event_type = $3)
  AND ($4::timestamptz IS NULL OR e.occurred_at >= $4)
  AND ($5::timestamptz IS NULL OR e.occurred_at <= $5)
  AND ($6::text IS NULL OR e.payload::text ILIKE '%' || $6 || '%')
  AND ($9::uuid IS NULL OR e.task_id = $9)
ORDER BY e.occurred_at DESC, e.sequence DESC
LIMIT $7 OFFSET $8;
