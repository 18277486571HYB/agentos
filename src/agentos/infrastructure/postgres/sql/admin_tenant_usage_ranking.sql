-- 平台管理：跨租户商业用量与费用排行（指定时间窗口）
-- 参数：$1=since（TIMESTAMPTZ）, $2=limit（INTEGER）
WITH usage_agg AS (
    SELECT
        tenant_id,
        COALESCE(SUM(quantity) FILTER (WHERE category = 'llm_input_tokens'), 0)::bigint
            AS input_tokens,
        COALESCE(SUM(quantity) FILTER (WHERE category = 'llm_output_tokens'), 0)::bigint
            AS output_tokens,
        COALESCE(SUM(quantity) FILTER (
            WHERE category IN ('llm_input_tokens', 'llm_output_tokens')
        ), 0)::bigint
            AS total_tokens,
        COALESCE(SUM(quantity) FILTER (WHERE category = 'tool_call'), 0)::bigint
            AS tool_calls,
        COALESCE(SUM(unit_cost_micro_usd) FILTER (WHERE category = 'llm_cost'), 0)::bigint
            AS cost_micro_usd,
        COUNT(*) FILTER (WHERE category = 'llm_cost_unresolved')::bigint
            AS unresolved_cost_records
    FROM usage_records
    WHERE occurred_at >= $1
    GROUP BY tenant_id
),
task_agg AS (
    SELECT
        tenant_id,
        COUNT(*)::bigint                                               AS task_total,
        COUNT(*) FILTER (WHERE status = 'completed')::bigint           AS task_completed,
        COUNT(*) FILTER (WHERE status = 'failed')::bigint              AS task_failed
    FROM tasks
    WHERE created_at >= $1
    GROUP BY tenant_id
)
SELECT
    COALESCE(u.tenant_id, t.tenant_id)                                 AS tenant_id,
    COALESCE(u.input_tokens, 0)::bigint                                AS input_tokens,
    COALESCE(u.output_tokens, 0)::bigint                               AS output_tokens,
    COALESCE(u.total_tokens, 0)::bigint                                AS total_tokens,
    COALESCE(u.tool_calls, 0)::bigint                                  AS tool_calls,
    COALESCE(u.cost_micro_usd, 0)::bigint                              AS cost_micro_usd,
    COALESCE(u.unresolved_cost_records, 0)::bigint                     AS unresolved_cost_records,
    COALESCE(t.task_total, 0)::bigint                                  AS task_total,
    COALESCE(t.task_completed, 0)::bigint                              AS task_completed,
    COALESCE(t.task_failed, 0)::bigint                                 AS task_failed
FROM usage_agg u
FULL OUTER JOIN task_agg t
             ON t.tenant_id = u.tenant_id
ORDER BY COALESCE(u.cost_micro_usd, 0) DESC,
         COALESCE(u.total_tokens, 0) DESC,
         COALESCE(t.task_total, 0) DESC
LIMIT $2;
