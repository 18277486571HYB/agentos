-- 平台管理：窗口内按工具维度的执行失败率、重试次数与耗时排行（Top 20）
-- 参数：$1=since（TIMESTAMPTZ）, $2=limit（INTEGER）
SELECT
    tool_name,
    COUNT(*)::bigint                                                   AS total_calls,
    COUNT(*) FILTER (WHERE status = 'succeeded')::bigint               AS succeeded_calls,
    COUNT(*) FILTER (WHERE status = 'failed')::bigint                  AS failed_calls,
    COUNT(*) FILTER (WHERE status = 'timed_out')::bigint               AS timed_out_calls,
    COUNT(*) FILTER (WHERE status = 'unknown')::bigint                 AS unknown_calls,
    COALESCE(SUM(GREATEST(attempt - 1, 0)), 0)::bigint                 AS retry_count,
    COALESCE(
        AVG(EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000.0)
        FILTER (WHERE started_at IS NOT NULL AND finished_at IS NOT NULL),
        0
    )::double precision                                                AS avg_duration_ms
FROM executions
WHERE created_at >= $1
GROUP BY tool_name
ORDER BY (COUNT(*) FILTER (WHERE status IN ('failed', 'timed_out', 'unknown'))) DESC,
         COUNT(*) DESC
LIMIT $2;
