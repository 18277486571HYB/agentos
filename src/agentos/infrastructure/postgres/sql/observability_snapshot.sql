-- 可观测性：Worker 链路健康度一次性投影（/metrics 业务指标段）。
-- 单条多行结果集：metric 名 + 标签 + 值，由 Python 侧映射为 Prometheus 样本。
-- 控制通道查询（跨租户全局），只在 /metrics 抓取时执行，不进热路径。

SELECT 'outbox_pending' AS metric, '' AS label, count(*)::float8 AS value
FROM outbox
WHERE delivered_at IS NULL AND failed_at IS NULL

UNION ALL
SELECT 'outbox_failed', '', count(*)::float8
FROM outbox
WHERE failed_at IS NOT NULL

UNION ALL
SELECT 'tasks_by_status', status, count(*)::float8
FROM tasks
GROUP BY status

UNION ALL
SELECT 'cost_pending_reconciliation', '', count(*)::float8
FROM (
    SELECT DISTINCT u.tenant_id, u.correlation_id
    FROM usage_records u
    WHERE u.correlation_id IS NOT NULL
      AND u.category IN ('llm_input_tokens', 'llm_output_tokens')
      AND u.metadata->>'new_api_request_id' IS NOT NULL
      AND NOT EXISTS (
            SELECT 1 FROM usage_records c
            WHERE c.tenant_id = u.tenant_id
              AND c.correlation_id = u.correlation_id
              AND c.category IN ('llm_cost', 'llm_cost_unresolved')
      )
) pending

UNION ALL
SELECT 'cost_unresolved_total', '', count(*)::float8
FROM usage_records
WHERE category = 'llm_cost_unresolved'

UNION ALL
SELECT 'tokens_24h', 'input', coalesce(sum(quantity), 0)::float8
FROM usage_records
WHERE category = 'llm_input_tokens' AND occurred_at > now() - interval '24 hours'

UNION ALL
SELECT 'tokens_24h', 'output', coalesce(sum(quantity), 0)::float8
FROM usage_records
WHERE category = 'llm_output_tokens' AND occurred_at > now() - interval '24 hours'

UNION ALL
SELECT 'cost_micro_usd_24h', '', coalesce(sum(unit_cost_micro_usd), 0)::float8
FROM usage_records
WHERE category = 'llm_cost' AND occurred_at > now() - interval '24 hours';
