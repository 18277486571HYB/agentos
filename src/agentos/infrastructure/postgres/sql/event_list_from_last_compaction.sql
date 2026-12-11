-- 按最新 CONTEXT_COMPACTED 压缩点仅加载活跃事件（消除长会话冷启动全量扫表）
-- 找不到压缩事件时返回全部事件；存在压缩事件时返回最新压缩事件本身及其覆盖边界之后的事件。
-- 参数：$1=session_id, $2=tenant_id
WITH latest_compaction AS (
    SELECT
        sequence,
        CASE
            WHEN (payload->>'compressed_to_sequence') ~ '^[0-9]+$'
                THEN (payload->>'compressed_to_sequence')::BIGINT
            ELSE sequence
        END AS covered_seq
    FROM agent_events
    WHERE session_id = $1
      AND tenant_id = $2
      AND event_type = 'context_compacted'
    ORDER BY sequence DESC
    LIMIT 1
)
SELECT id, tenant_id, session_id, task_id, event_type,
       payload, schema_version, sequence, step_index,
       correlation_id, occurred_at
FROM agent_events
WHERE session_id = $1
  AND tenant_id = $2
  AND (
      NOT EXISTS (SELECT 1 FROM latest_compaction)
      OR sequence = (SELECT sequence FROM latest_compaction)
      OR sequence > (SELECT covered_seq FROM latest_compaction)
  )
ORDER BY sequence ASC;
