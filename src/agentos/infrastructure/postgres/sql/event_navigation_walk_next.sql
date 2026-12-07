-- 沿 next 指针向后遍历 Event Chain，最多 $4 步；返回不含锚点、按 sequence 升序。
-- $1 tenant_id, $2 session_id, $3 anchor_event_id, $4 steps
WITH RECURSIVE chain AS (
    SELECT
        n.tenant_id, n.session_id, n.event_id, n.sequence,
        n.prev_event_id, n.next_event_id, 1 AS depth
    FROM agent_event_navigation AS n
    WHERE n.tenant_id = $1
      AND n.session_id = $2
      AND n.event_id = $3
    UNION ALL
    SELECT
        p.tenant_id, p.session_id, p.event_id, p.sequence,
        p.prev_event_id, p.next_event_id, c.depth + 1
    FROM agent_event_navigation AS p
    JOIN chain AS c ON p.event_id = c.next_event_id
    WHERE p.tenant_id = $1
      AND p.session_id = $2
      AND c.depth < $4 + 1
)
SELECT tenant_id, session_id, event_id, sequence, prev_event_id, next_event_id
FROM chain
WHERE depth > 1
ORDER BY sequence ASC
