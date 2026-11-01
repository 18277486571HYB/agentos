-- 租户按模型聚合的用量与费用明细（指定时间窗口内，按费用倒序）
-- 参数：$1=tenant_id, $2=since（TIMESTAMPTZ）, $3=until（TIMESTAMPTZ，可为 NULL）,
--       $4=session_id（UUID，可为 NULL）, $5=limit
-- 只统计带 model_id 的模型用量行；工具调用等无模型归属的行由汇总查询单独统计。
-- 用子查询包裹聚合结果：ORDER BY 只能用输出列名，不能在同层表达式里引用别名。
SELECT *
FROM (
    SELECT
        model_id,
        COALESCE(SUM(quantity) FILTER (WHERE category = 'llm_input_tokens'), 0)  AS input_tokens,
        COALESCE(SUM(quantity) FILTER (WHERE category = 'llm_output_tokens'), 0) AS output_tokens,
        COALESCE(SUM(unit_cost_micro_usd) FILTER (WHERE category = 'llm_cost'), 0)
                                                                                 AS cost_micro_usd,
        COUNT(*) FILTER (WHERE category = 'llm_cost_unresolved')                 AS unresolved_cost_records
    FROM usage_records
    WHERE tenant_id = $1
      AND occurred_at >= $2
      AND ($3::timestamptz IS NULL OR occurred_at < $3)
      AND ($4::uuid IS NULL OR session_id = $4)
      AND model_id IS NOT NULL
    GROUP BY model_id
) AS per_model
ORDER BY cost_micro_usd DESC, input_tokens + output_tokens DESC
LIMIT $5;
