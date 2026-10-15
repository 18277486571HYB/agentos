-- 选取对账窗口已过、仍无权威费用的模型调用：由 CostReconciler 写入
-- llm_cost_unresolved 终态标记（费用未知，不伪造为 0），使账本收敛。
--
-- 与 usage_cost_pending.sql 的差别只有时间条件：窗口内是「待对账」，
-- 窗口外是「放弃补费」。
-- 参数：$1=limit（单轮最多返回条数）；$2=window_seconds（对账窗口，秒）
SELECT
    u.tenant_id                                        AS tenant_id,
    u.agent_id                                         AS agent_id,
    u.session_id                                       AS session_id,
    u.task_id                                          AS task_id,
    u.run_id                                           AS run_id,
    MAX(u.model_id)                                    AS model_id,
    u.correlation_id                                   AS correlation_id,
    (regexp_match(u.correlation_id, ':step:(\d+)$'))[1]::int AS step_index,
    COALESCE(SUM(u.quantity) FILTER (WHERE u.category = 'llm_input_tokens'), 0)  AS input_tokens,
    COALESCE(SUM(u.quantity) FILTER (WHERE u.category = 'llm_output_tokens'), 0) AS output_tokens,
    COALESCE(SUM(u.quantity) FILTER (WHERE u.category IN ('llm_input_tokens', 'llm_output_tokens')), 0)
                                                       AS total_tokens,
    MAX(u.metadata->>'new_api_request_id')             AS request_id,
    MAX(u.occurred_at)                                 AS occurred_at
FROM usage_records u
WHERE u.correlation_id IS NOT NULL
  AND u.category IN ('llm_input_tokens', 'llm_output_tokens')
  AND u.metadata->>'new_api_request_id' IS NOT NULL
  AND u.occurred_at <= NOW() - make_interval(secs => $2)
  AND NOT EXISTS (
        SELECT 1 FROM usage_records c
        WHERE c.tenant_id = u.tenant_id
          AND c.correlation_id = u.correlation_id
          AND c.category IN ('llm_cost', 'llm_cost_unresolved')
  )
GROUP BY u.tenant_id, u.agent_id, u.session_id, u.task_id, u.run_id, u.correlation_id
ORDER BY MAX(u.occurred_at) ASC
LIMIT $1;
