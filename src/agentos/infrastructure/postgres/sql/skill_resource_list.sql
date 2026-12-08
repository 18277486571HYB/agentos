-- 列出 Skill 的全部资源文件（含完整 content，供平台同步与包导出使用；轻量清单请用 skill_resource_list_meta.sql）
-- 参数：$1=skill_id(UUID 文本), $2=tenant_id
SELECT id, skill_id, tenant_id, path, content, content_hash, created_at
FROM skill_resources
WHERE skill_id = $1::uuid
  AND tenant_id IN ($2, '__platform__')
ORDER BY path ASC;
