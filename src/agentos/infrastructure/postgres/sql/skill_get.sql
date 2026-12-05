-- 按 ID 查询 Skill（本租户 + 平台 __platform__，与 RLS 策略一致）
-- 参数：$1=id(UUID 文本), $2=tenant_id
SELECT id, tenant_id, name, display_name, description, instructions,
       tool_names, version, status, content_hash, source, metadata,
       created_by, created_at, updated_at
FROM skills
WHERE id = $1::uuid
  AND tenant_id IN ($2, '__platform__');
