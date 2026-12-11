-- 按 ID 和租户查询活跃长期记忆。
-- 参数：$1=id, $2=tenant_id
SELECT id, tenant_id, scope, user_id, category, memory_key,
       content, tags, importance, source_session_id,
       status, created_at, updated_at, last_accessed_at
FROM long_term_memories
WHERE id = $1
  AND tenant_id = $2
  AND status = 'active';
