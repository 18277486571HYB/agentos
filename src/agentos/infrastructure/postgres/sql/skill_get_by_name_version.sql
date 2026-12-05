-- 按 name + version 查询 Skill（上传去重、平台传播 id 对齐、
-- Session 版本锚定的精确加载）
-- 参数：$1=name, $2=version, $3=tenant_id
-- 租户条件含平台哨兵：平台 Skill 传播到租户库的副本按 __platform__ 归主，
-- 锚定 (name, version) 的运行时加载必须能读到它。
SELECT id, tenant_id, name, display_name, description, instructions,
       tool_names, version, status, content_hash, source, metadata,
       created_by, created_at, updated_at
FROM skills
WHERE name = $1
  AND version = $2
  AND tenant_id IN ($3, '__platform__');
