-- 沿 next 指针向后遍历 Chunk Chain，最多 $4 步；不跨来源事件。
-- 返回不含锚点、按 chunk_index 升序。
-- $1 tenant_id, $2 session_id, $3 anchor_chunk_id, $4 steps
WITH RECURSIVE chain AS (
    SELECT
        c.tenant_id, c.session_id, c.chunk_id, c.source_event_id,
        c.source_sequence, c.chunk_index, c.prev_chunk_id, c.next_chunk_id,
        c.start_offset, c.end_offset, c.content, c.content_hash,
        c.chunker_version, 1 AS depth
    FROM agent_event_chunks AS c
    WHERE c.tenant_id = $1::varchar
      AND c.session_id = $2::uuid
      AND c.chunk_id = $3::uuid
    UNION ALL
    SELECT
        p.tenant_id, p.session_id, p.chunk_id, p.source_event_id,
        p.source_sequence, p.chunk_index, p.prev_chunk_id, p.next_chunk_id,
        p.start_offset, p.end_offset, p.content, p.content_hash,
        p.chunker_version, chain.depth + 1
    FROM agent_event_chunks AS p
    JOIN chain ON p.chunk_id = chain.next_chunk_id
    WHERE p.tenant_id = $1::varchar
      AND p.session_id = $2::uuid
      AND p.source_event_id = chain.source_event_id
      AND chain.depth < $4::integer + 1
)
SELECT
    tenant_id, session_id, chunk_id, source_event_id, source_sequence,
    chunk_index, prev_chunk_id, next_chunk_id, start_offset, end_offset,
    content, content_hash, chunker_version
FROM chain
WHERE depth > 1
ORDER BY chunk_index ASC
