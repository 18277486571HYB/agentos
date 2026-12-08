-- 在单个 Skill 的资源文件中粗筛包含关键词的资源（供 skills.grep_resources 使用）
-- 仅返回命中的资源行，未命中文件不跨网络传输；Python 侧再提取精确行号与上下文。
-- 参数：$1=skill_id(UUID 文本), $2=tenant_id, $3=keyword(小写字面量),
--       $4=path_prefix(可为 NULL), $5=limit
SELECT id, skill_id, tenant_id, path, content, content_hash, created_at
FROM skill_resources
WHERE skill_id = $1::uuid
  AND tenant_id IN ($2, '__platform__')
  AND ($4::text IS NULL OR left(path, char_length($4::text)) = $4::text)
  AND position(lower($3::text) in lower(content)) > 0
ORDER BY path ASC
LIMIT $5;
