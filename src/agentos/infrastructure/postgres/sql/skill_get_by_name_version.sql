-- 按 name + version 查询 Skill（上传去重、平台传播 id 对齐）
-- 参数：$1=name, $2=version, $3=tenant_id
SELECT id, tenant_id, name, display_name, description, instructions,
       tool_names, version, status, content_hash, source, metadata,
       created_by, created_at, updated_at
FROM skills
WHERE name = $1
  AND version = $2
  AND tenant_id = $3;
