-- 软删除长期记忆：支持按 id 或按 (scope, user_id, memory_key) 删除，并严格校验租户与归属。
-- 参数：$1=tenant_id, $2=id(UUID|NULL), $3=scope(TEXT|NULL),
--       $4=user_id(TEXT|NULL), $5=memory_key(TEXT|NULL), $6=updated_at
UPDATE long_term_memories
SET status = 'deleted',
    updated_at = $6
WHERE tenant_id = $1
  AND status = 'active'
  AND ($2::uuid IS NULL OR id = $2)
  AND ($3::text IS NULL OR scope = $3)
  AND ($4::text IS NULL OR user_id = $4)
  AND ($5::text IS NULL OR memory_key = $5)
  AND ($2::uuid IS NOT NULL OR $5::text IS NOT NULL)
RETURNING id;
