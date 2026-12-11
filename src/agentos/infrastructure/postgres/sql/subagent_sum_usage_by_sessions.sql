-- 按 session_id 批量汇总调用树中每个节点的 Token、权威费用与工具调用次数。
-- 参数：$1=tenant_id, $2=session_id[]
SELECT
    session_id,
    COALESCE(SUM(CASE WHEN category = 'input_tokens' THEN quantity ELSE 0 END), 0)::BIGINT AS input_tokens,
    COALESCE(SUM(CASE WHEN category = 'output_tokens' THEN quantity ELSE 0 END), 0)::BIGINT AS output_tokens,
    COALESCE(SUM(CASE WHEN category IN ('input_tokens', 'output_tokens') THEN quantity ELSE 0 END), 0)::BIGINT AS total_tokens,
    COALESCE(SUM(COALESCE(unit_cost_micro_usd, 0)), 0)::BIGINT AS cost_micro_usd,
    COALESCE(SUM(CASE WHEN category = 'tool_calls' THEN quantity ELSE 0 END), 0)::BIGINT AS tool_calls
FROM usage_records
WHERE tenant_id = $1
  AND session_id = ANY($2::uuid[])
GROUP BY session_id;
