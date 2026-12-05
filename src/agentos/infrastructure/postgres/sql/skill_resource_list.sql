-- 列出 Skill 的全部资源文件（资源清单，不含 content 供轻量列表）
-- 参数：$1=skill_id(UUID 文本), $2=tenant_id
SELECT id, skill_id, tenant_id, path, content, content_hash, created_at
FROM skill_resources
WHERE skill_id = $1::uuid
  AND tenant_id IN ($2, '__platform__')
ORDER BY path ASC;
