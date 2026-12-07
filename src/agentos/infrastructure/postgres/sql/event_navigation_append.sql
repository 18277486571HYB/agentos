-- 追加 Event Chain 导航节点：插入节点，并回填前一节点的 next 指针。
-- 调用方已持有 Session 行锁（EventStore.append 流程），同 Session 追加串行，
-- 前驱查询无需额外加锁。
-- 参数显式转型：UNION ALL 两分支会先解析未定类型参数，不转会被推断成 text。
-- $1 tenant_id, $2 session_id, $3 sequence, $4 event_id
WITH prev_node AS (
    SELECT event_id
    FROM agent_event_navigation
    WHERE tenant_id = $1::varchar
      AND session_id = $2::uuid
      AND sequence < $3::bigint
    ORDER BY sequence DESC
    LIMIT 1
), inserted AS (
    INSERT INTO agent_event_navigation (
        tenant_id, session_id, event_id, sequence, prev_event_id
    )
    SELECT $1::varchar, $2::uuid, $4::uuid, $3::bigint, prev_node.event_id
    FROM prev_node
    UNION ALL
    SELECT $1::varchar, $2::uuid, $4::uuid, $3::bigint, NULL
    WHERE NOT EXISTS (SELECT 1 FROM prev_node)
    RETURNING prev_event_id
)
UPDATE agent_event_navigation AS nav
SET next_event_id = $4::uuid
WHERE nav.event_id = (SELECT prev_event_id FROM inserted)
