-- 删除 Skill 的全部资源（重传同版本时先清后写；id 由外键 CASCADE 兜底）
-- 参数：$1=skill_id(UUID 文本), $2=tenant_id
DELETE FROM skill_resources
WHERE skill_id = $1::uuid
  AND tenant_id = $2;
