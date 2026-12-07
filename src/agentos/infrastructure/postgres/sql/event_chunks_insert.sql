-- 批量插入事件 Chunk（整事件替换的第二步）。
-- 参数列按数组并行展开；同一 chunk_id 重复插入时忽略，保证幂等。
-- $1 tenant_id, $2 session_id[], $3 chunk_id[], $4 source_event_id[],
-- $5 source_sequence[], $6 chunk_index[], $7 prev_chunk_id[], $8 next_chunk_id[],
-- $9 start_offset[], $10 end_offset[], $11 content[], $12 content_hash[],
-- $13 chunker_version
INSERT INTO agent_event_chunks (
    tenant_id, session_id, chunk_id, source_event_id, source_sequence,
    chunk_index, prev_chunk_id, next_chunk_id, start_offset, end_offset,
    content, content_hash, chunker_version
)
SELECT
    $1::varchar,
    t.session_id, t.chunk_id, t.source_event_id, t.source_sequence,
    t.chunk_index, t.prev_chunk_id, t.next_chunk_id,
    t.start_offset, t.end_offset, t.content, t.content_hash, $13::varchar
FROM unnest(
    $2::uuid[], $3::uuid[], $4::uuid[], $5::bigint[], $6::integer[],
    $7::uuid[], $8::uuid[], $9::integer[], $10::integer[],
    $11::text[], $12::text[]
) AS t(
    session_id, chunk_id, source_event_id, source_sequence, chunk_index,
    prev_chunk_id, next_chunk_id, start_offset, end_offset, content, content_hash
)
ON CONFLICT (tenant_id, chunk_id) DO NOTHING
