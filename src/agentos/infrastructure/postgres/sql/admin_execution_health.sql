-- 平台管理：窗口内 Durable Execution 执行健康与重试汇总（跨租户控制通道只读查询）
-- 参数：$1=since（TIMESTAMPTZ）
SELECT
    status,
    COUNT(*)::bigint                                                   AS total_count,
    COALESCE(SUM(GREATEST(attempt - 1, 0)), 0)::bigint                 AS retry_count,
    COALESCE(
        AVG(EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000.0)
        FILTER (WHERE started_at IS NOT NULL AND finished_at IS NOT NULL),
        0
    )::double precision                                                AS avg_duration_ms,
    COALESCE(
        PERCENTILE_CONT(0.95) WITHIN GROUP (
            ORDER BY EXTRACT(EPOCH FROM (finished_at - started_at)) * 1000.0
        ) FILTER (WHERE started_at IS NOT NULL AND finished_at IS NOT NULL),
        0
    )::double precision                                                AS p95_duration_ms
FROM executions
WHERE created_at >= $1
GROUP BY status
ORDER BY status;
