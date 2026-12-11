-- 写入或幂等更新跨会话长期记忆。
-- 当 memory_key 非空且同 (tenant_id, scope, user_id, memory_key) 已存在 active 记录时覆盖更新。
-- 参数：$1=id, $2=tenant_id, $3=scope, $4=user_id, $5=category, $6=memory_key,
--       $7=content, $8=tags, $9=importance, $10=source_session_id,
--       $11=status, $12=created_at, $13=updated_at
INSERT INTO long_term_memories (
    id, tenant_id, scope, user_id, category, memory_key,
    content, tags, importance, source_session_id,
    status, created_at, updated_at, last_accessed_at
)
VALUES (
    $1, $2, $3, $4, $5, $6,
    $7, $8, $9, $10,
    $11, $12, $13, NULL
)
ON CONFLICT (tenant_id, scope, user_id, memory_key)
WHERE status = 'active' AND memory_key IS NOT NULL
DO UPDATE SET
    category          = EXCLUDED.category,
    content           = EXCLUDED.content,
    tags              = EXCLUDED.tags,
    importance        = EXCLUDED.importance,
    source_session_id = COALESCE(EXCLUDED.source_session_id, long_term_memories.source_session_id),
    updated_at        = EXCLUDED.updated_at
RETURNING id, tenant_id, scope, user_id, category, memory_key,
          content, tags, importance, source_session_id,
          status, created_at, updated_at, last_accessed_at;
