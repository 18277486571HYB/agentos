-- 用量明细分页（按时间倒序）
-- 参数：$1=tenant_id, $2=since, $3=until（可为 NULL）,
--       $4=category（可为 NULL）, $5=tool_name（可为 NULL，匹配 metadata.tool_name）,
--       $6=limit, $7=offset
SELECT id, tenant_id, agent_id, session_id, task_id, run_id, category, quantity,
       model_id, unit_cost_micro_usd, correlation_id, metadata, occurred_at
FROM usage_records
WHERE tenant_id = $1
  AND occurred_at >= $2
  AND ($3::timestamptz IS NULL OR occurred_at < $3)
  AND ($4::text IS NULL OR category = $4)
  AND ($5::text IS NULL OR metadata->>'tool_name' = $5)
ORDER BY occurred_at DESC, id
LIMIT $6 OFFSET $7;
