-- 平台管理：监控趋势时间序列（按 hour 或 day 分桶聚合 Token / 费用 / 任务 / 工具）
-- 参数：$1=granularity（白名单：'hour' 或 'day'）, $2=since（TIMESTAMPTZ）
WITH usage_buckets AS (
    SELECT
        date_trunc($1, occurred_at)                                    AS bucket,
        COALESCE(SUM(quantity) FILTER (
            WHERE category IN ('llm_input_tokens', 'llm_output_tokens')
        ), 0)::bigint                                                  AS total_tokens,
        COALESCE(SUM(unit_cost_micro_usd) FILTER (WHERE category = 'llm_cost'), 0)::bigint
                                                                       AS cost_micro_usd,
        COALESCE(SUM(quantity) FILTER (WHERE category = 'tool_call'), 0)::bigint
                                                                       AS tool_calls
    FROM usage_records
    WHERE occurred_at >= $2
    GROUP BY 1
),
task_buckets AS (
    SELECT
        date_trunc($1, created_at)                                     AS bucket,
        COUNT(*)::bigint                                               AS task_total,
        COUNT(*) FILTER (WHERE status = 'failed')::bigint              AS task_failed
    FROM tasks
    WHERE created_at >= $2
    GROUP BY 1
)
SELECT
    COALESCE(u.bucket, t.bucket)                                       AS bucket,
    COALESCE(u.total_tokens, 0)::bigint                                AS total_tokens,
    COALESCE(u.cost_micro_usd, 0)::bigint                              AS cost_micro_usd,
    COALESCE(u.tool_calls, 0)::bigint                                  AS tool_calls,
    COALESCE(t.task_total, 0)::bigint                                  AS task_total,
    COALESCE(t.task_failed, 0)::bigint                                 AS task_failed
FROM usage_buckets u
FULL OUTER JOIN task_buckets t
             ON t.bucket = u.bucket
ORDER BY bucket ASC;
