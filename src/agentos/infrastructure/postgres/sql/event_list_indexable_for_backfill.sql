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
    e.occurred_at
FROM agent_events AS e
WHERE (
        e.event_type IN ('user_message', 'model_response', 'tool_result', 'tool_error')
        OR (
            e.event_type = 'task_created'
            AND COALESCE(e.payload->>'input_message', '') <> ''
            AND NOT EXISTS (
                SELECT 1
                FROM agent_events AS user_event
                WHERE user_event.tenant_id = e.tenant_id
                  AND user_event.session_id = e.session_id
                  AND user_event.task_id = e.task_id
                  AND user_event.event_type = 'user_message'
            )
        )
    )
  AND ($1::timestamptz IS NULL OR (e.occurred_at, e.id) > ($1::timestamptz, $2::uuid))
ORDER BY e.occurred_at ASC, e.id ASC
LIMIT $3
