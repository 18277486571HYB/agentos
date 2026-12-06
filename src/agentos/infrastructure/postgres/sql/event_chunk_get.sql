-- 读取单个 Chunk；租户与会话必须同时匹配（防止跨会话读取）。
-- $1 tenant_id, $2 session_id, $3 chunk_id
SELECT
    tenant_id, session_id, chunk_id, source_event_id, source_sequence,
    chunk_index, prev_chunk_id, next_chunk_id, start_offset, end_offset,
    content, content_hash, chunker_version
FROM agent_event_chunks
WHERE tenant_id = $1::varchar
  AND session_id = $2::uuid
  AND chunk_id = $3::uuid
