-- 选取需要成本对账的模型调用：有 token 记录、但还没有 llm_cost 记录。
--
-- 语义：每个模型调用以「model:<run_id>:step:<n>」为 correlation_id 写入输入/输出 token；
--       对账完成后会写入一条 llm_cost 记录（同一 correlation_id，category=llm_cost）。
--       本查询返回「已结算 token 但尚未结算费用」的调用，供 CostReconciler 逐条对账。
-- 参数：$1=limit（单轮最多返回条数）
-- 返回：tenant_id, agent_id, session_id, task_id, run_id, model_id,
--       correlation_id, step_index, input_tokens, output_tokens, total_tokens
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
  -- 只对「已记录 New API request_id」的调用对账：没有 request_id 就无法回查权威费用，
  -- 排除它们可避免队首阻塞（否则未可对账的行会一直占据 LIMIT）。
  AND u.metadata->>'new_api_request_id' IS NOT NULL
  -- 只回查近期调用：超过 30 分钟仍未取到日志的调用放弃补费（费用保持未知），
  -- 避免永久无法对账的历史行反复占用每轮配额。
  AND u.occurred_at > NOW() - INTERVAL '30 minutes'
  AND NOT EXISTS (
        SELECT 1 FROM usage_records c
        WHERE c.tenant_id = u.tenant_id
          AND c.correlation_id = u.correlation_id
          AND c.category = 'llm_cost'
  )
GROUP BY u.tenant_id, u.agent_id, u.session_id, u.task_id, u.run_id, u.correlation_id
ORDER BY MAX(u.occurred_at) ASC
LIMIT $1;
