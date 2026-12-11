-- 批量刷新命中记忆的最后访问时间，便于后续治理排序与冷热分析。
-- 参数：$1=tenant_id, $2=id[], $3=accessed_at
UPDATE long_term_memories
SET last_accessed_at = $3
WHERE tenant_id = $1
  AND id = ANY($2::uuid[])
  AND status = 'active';
