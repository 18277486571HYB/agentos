-- 用量明细总数（与 usage_list_records.sql 使用完全相同的过滤条件）
-- 参数：$1=tenant_id, $2=since, $3=until（可为 NULL）,
--       $4=category（可为 NULL）, $5=tool_name（可为 NULL）
SELECT COUNT(*) AS total
FROM usage_records
WHERE tenant_id = $1
  AND occurred_at >= $2
  AND ($3::timestamptz IS NULL OR occurred_at < $3)
  AND ($4::text IS NULL OR category = $4)
  AND ($5::text IS NULL OR metadata->>'tool_name' = $5);
