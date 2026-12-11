-- 检索跨会话长期记忆（支持按 user_id、scope、category 与关键词过滤）。
-- 传入 user_id 时同时返回该用户的 user 记忆以及本租户共享的 tenant 记忆；
-- 不传 user_id（平台/租户管理视图）时返回符合其余过滤条件的租户全量记忆。
-- 参数：$1=tenant_id, $2=user_id(TEXT|NULL), $3=scope(TEXT|NULL),
--       $4=category(TEXT|NULL), $5=query(TEXT|NULL), $6=limit, $7=offset
SELECT id, tenant_id, scope, user_id, category, memory_key,
       content, tags, importance, source_session_id,
       status, created_at, updated_at, last_accessed_at
FROM long_term_memories
WHERE tenant_id = $1
  AND status = 'active'
  AND (
      $2::text IS NULL
      OR scope = 'tenant'
      OR (scope = 'user' AND user_id = $2)
  )
  AND ($3::text IS NULL OR scope = $3)
  AND ($4::text IS NULL OR category = $4)
  AND (
      $5::text IS NULL
      OR $5 = ''
      OR content ILIKE '%' || $5 || '%'
      OR COALESCE(memory_key, '') ILIKE '%' || $5 || '%'
      OR EXISTS (
          SELECT 1 FROM unnest(tags) AS t WHERE t ILIKE '%' || $5 || '%'
      )
  )
ORDER BY importance DESC, updated_at DESC
LIMIT $6 OFFSET $7;
