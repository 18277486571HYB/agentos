-- 按 session_id 批量汇总调用树中每个节点的 Token、权威费用与工具调用次数。
-- 参数：$1=tenant_id, $2=session_id[]
SELECT
    session_id,
    COALESCE(SUM(quantity) FILTER (WHERE category = 'llm_input_tokens'), 0)::BIGINT AS input_tokens,
    COALESCE(SUM(quantity) FILTER (WHERE category = 'llm_output_tokens'), 0)::BIGINT AS output_tokens,
    COALESCE(
        SUM(quantity) FILTER (WHERE category IN ('llm_input_tokens', 'llm_output_tokens')), 0
    )::BIGINT AS total_tokens,
    COALESCE(
        SUM(unit_cost_micro_usd) FILTER (WHERE category = 'llm_cost'), 0
    )::BIGINT AS cost_micro_usd,
    COALESCE(SUM(quantity) FILTER (WHERE category = 'tool_call'), 0)::BIGINT AS tool_calls
FROM usage_records
WHERE tenant_id = $1
  AND session_id = ANY($2::uuid[])
GROUP BY session_id;
