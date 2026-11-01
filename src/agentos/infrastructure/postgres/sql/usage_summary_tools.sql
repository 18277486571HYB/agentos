-- 租户按工具聚合的调用次数（指定时间窗口内）
-- 参数：$1=tenant_id, $2=since（TIMESTAMPTZ）, $3=until（TIMESTAMPTZ，可为 NULL）,
--       $4=session_id（UUID，可为 NULL）
--
-- 口径（AgentOS 只提供事实，不做定价）：
--   attempts      = 实际执行尝试次数，每次执行一条 tool_call 记录；
--   logical_calls = 按 metadata.logical_call_id（模型给出的 tool_call.id）去重；
--   success/failed/unknown = 按 metadata.status 拆分最终判定状态。
-- 重试或 Recovery 会让 attempts 大于 logical_calls，业务侧自行选择计费口径。
SELECT
    COALESCE(NULLIF(metadata->>'tool_name', ''), '(unknown)')       AS tool_name,
    COUNT(*)                                                         AS attempts,
    COUNT(DISTINCT NULLIF(metadata->>'logical_call_id', ''))         AS logical_calls,
    COUNT(*) FILTER (WHERE metadata->>'status' = 'success')          AS success,
    COUNT(*) FILTER (WHERE metadata->>'status' = 'failed')           AS failed,
    COUNT(*) FILTER (WHERE metadata->>'status' = 'unknown')          AS unknown
FROM usage_records
WHERE tenant_id = $1
  AND occurred_at >= $2
  AND ($3::timestamptz IS NULL OR occurred_at < $3)
  AND ($4::uuid IS NULL OR session_id = $4)
  AND category = 'tool_call'
GROUP BY 1
ORDER BY attempts DESC, tool_name;
