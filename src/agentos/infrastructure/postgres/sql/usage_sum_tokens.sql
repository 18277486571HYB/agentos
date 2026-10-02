-- 统计租户在指定时间后的 token 累计用量（输入 + 输出 token）
-- 参数：$1=tenant_id, $2=since（TIMESTAMPTZ）
SELECT COALESCE(SUM(quantity), 0) AS total_tokens
FROM usage_records
WHERE tenant_id = $1
  AND occurred_at >= $2
  AND category IN ('llm_input_tokens', 'llm_output_tokens');
