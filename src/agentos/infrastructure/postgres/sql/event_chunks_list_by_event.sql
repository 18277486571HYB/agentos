-- 按来源事件列出全部 Chunk（重建 / 审计 / ES 回填）。
-- $1 tenant_id, $2 source_event_id
SELECT
    tenant_id, session_id, chunk_id, source_event_id, source_sequence,
    chunk_index, prev_chunk_id, next_chunk_id, start_offset, end_offset,
    content, content_hash, chunker_version
FROM agent_event_chunks
WHERE tenant_id = $1::varchar
  AND source_event_id = $2::uuid
ORDER BY chunk_index ASC
