SELECT
    id,
    tenant_id,
    session_id,
    task_id,
    event_type,
    payload,
    schema_version,
    sequence,
    step_index,
    correlation_id,
    occurred_at
FROM agent_events
WHERE id = $1
  AND tenant_id = $2
