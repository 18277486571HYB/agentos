-- 历史 Chunk 索引回填：按 (occurred_at, id) 游标分批读取可索引事件，
-- 并带出 Event Chain 前后指针（未进链的事件为 NULL）。
-- $1 游标 occurred_at（NULL 表示从头），$2 游标 id，$3 limit
SELECT
    e.id,
    e.tenant_id,
    e.session_id,
    e.task_id,
    e.event_type,
    e.payload,
    e.schema_version,
    e.sequence,
    e.step_index,
    e.correlation_id,
    e.occurred_at,
    n.prev_event_id,
    n.next_event_id
FROM agent_events AS e
LEFT JOIN agent_event_navigation AS n
    ON n.tenant_id = e.tenant_id
   AND n.session_id = e.session_id
   AND n.event_id = e.id
WHERE e.event_type IN (
        'user_message', 'model_response', 'tool_result', 'tool_error',
        'context_compacted'
    )
  AND ($1::timestamptz IS NULL OR (e.occurred_at, e.id) > ($1::timestamptz, $2::uuid))
ORDER BY e.occurred_at ASC, e.id ASC
LIMIT $3
