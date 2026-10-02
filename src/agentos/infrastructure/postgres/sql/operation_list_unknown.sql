-- 列出处于 UNKNOWN 状态的 Operation（供 Recovery Worker 核查），按 created_at 升序
-- 参数：$1=limit
SELECT operation_id, tenant_id, category, intent, status,
       result_summary, metadata, created_at, resolved_at
FROM operations
WHERE status = 'unknown'
ORDER BY created_at ASC
LIMIT $1;
