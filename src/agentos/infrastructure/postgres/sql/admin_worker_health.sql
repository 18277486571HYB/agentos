-- 平台管理：从活跃租约表汇总在线 Worker 节点及当前负载（只读）
WITH active_task_leases AS (
    SELECT
        worker_id,
        COUNT(*)::bigint AS active_tasks,
        MAX(acquired_at) AS last_seen_at
    FROM task_leases
    WHERE expires_at > NOW()
    GROUP BY worker_id
),
active_exec_leases AS (
    SELECT
        worker_id,
        COUNT(*)::bigint AS active_executions,
        MAX(renewed_at)  AS last_seen_at
    FROM execution_leases
    WHERE expires_at > NOW()
    GROUP BY worker_id
)
SELECT
    COALESCE(t.worker_id, e.worker_id)                AS worker_id,
    COALESCE(t.active_tasks, 0)::bigint               AS active_tasks,
    COALESCE(e.active_executions, 0)::bigint          AS active_executions,
    GREATEST(
        COALESCE(t.last_seen_at, to_timestamp(0)),
        COALESCE(e.last_seen_at, to_timestamp(0))
    )                                                 AS last_seen_at
FROM active_task_leases t
FULL OUTER JOIN active_exec_leases e
             ON e.worker_id = t.worker_id
ORDER BY (COALESCE(t.active_tasks, 0) + COALESCE(e.active_executions, 0)) DESC,
         last_seen_at DESC;
