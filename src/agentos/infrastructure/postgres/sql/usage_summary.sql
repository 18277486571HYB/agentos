-- 租户用量与费用汇总（指定时间窗口内）
-- 参数：$1=tenant_id, $2=since（TIMESTAMPTZ）, $3=until（TIMESTAMPTZ，可为 NULL 表示到当前）,
--       $4=session_id（UUID，可为 NULL 表示不按会话过滤）
-- 说明：usage_records 是 append-only 计费事实；llm_cost 由成本对账写入权威费用
--       （unit_cost_micro_usd），对账窗口内未取到费用的记为 llm_cost_unresolved。
SELECT
    COALESCE(SUM(quantity) FILTER (WHERE category = 'llm_input_tokens'), 0)  AS input_tokens,
    COALESCE(SUM(quantity) FILTER (WHERE category = 'llm_output_tokens'), 0) AS output_tokens,
    COALESCE(SUM(quantity) FILTER (
        WHERE category IN ('llm_input_tokens', 'llm_output_tokens')
    ), 0)                                                                    AS total_tokens,
    COALESCE(SUM(quantity) FILTER (WHERE category = 'tool_call'), 0)         AS tool_calls,
    COALESCE(SUM(unit_cost_micro_usd) FILTER (WHERE category = 'llm_cost'), 0)
                                                                             AS cost_micro_usd,
    COUNT(*) FILTER (WHERE category = 'llm_cost')                            AS cost_records,
    COUNT(*) FILTER (WHERE category = 'llm_cost_unresolved')                 AS unresolved_cost_records,
    COUNT(*)                                                                 AS record_count,
    COUNT(DISTINCT model_id) FILTER (WHERE model_id IS NOT NULL)             AS model_count
FROM usage_records
WHERE tenant_id = $1
  AND occurred_at >= $2
  AND ($3::timestamptz IS NULL OR occurred_at < $3)
  AND ($4::uuid IS NULL OR session_id = $4);
