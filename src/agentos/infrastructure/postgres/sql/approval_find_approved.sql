-- 查找某个 Task 上对某个工具「已批准且未过期」的 Approval
-- 判定口径：metadata.tool_name 命中、status='approved'、expires_at 未过。
-- 参数：$1=task_id, $2=tenant_id, $3=tool_name
SELECT id
FROM approvals
WHERE task_id = $1
  AND tenant_id = $2
  AND status = 'approved'
  AND metadata ->> 'tool_name' = $3
  AND expires_at > now()
ORDER BY created_at DESC
LIMIT 1;
