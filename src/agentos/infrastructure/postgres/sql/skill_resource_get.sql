-- 按 (skill_id, path) 读取单个资源文件
-- 参数：$1=skill_id(UUID 文本), $2=path, $3=tenant_id
SELECT id, skill_id, tenant_id, path, content, content_hash, created_at
FROM skill_resources
WHERE skill_id = $1::uuid
  AND path = $2
  AND tenant_id IN ($3, '__platform__');
