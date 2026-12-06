-- 删除来源事件的既有 Chunk（整事件替换的第一步）。
-- $1 tenant_id, $2 source_event_id
DELETE FROM agent_event_chunks
WHERE tenant_id = $1::varchar
  AND source_event_id = $2::uuid
