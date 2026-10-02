-- 统计租户在指定时间后的工具调用累计次数
-- 参数：$1=tenant_id, $2=since（TIMESTAMPTZ）
SELECT COALESCE(SUM(quantity), 0) AS total_tool_calls
FROM usage_records
WHERE tenant_id = $1
  AND occurred_at >= $2
  AND category = 'tool_call';
