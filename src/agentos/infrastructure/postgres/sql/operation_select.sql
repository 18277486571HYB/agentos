-- 按租户和 operation_id 查询 Operation
-- 参数：$1=operation_id, $2=tenant_id
SELECT operation_id, tenant_id, category, intent, status,
       result_summary, metadata, created_at, resolved_at
FROM operations
WHERE operation_id = $1
  AND tenant_id = $2;
