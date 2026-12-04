-- 原子领取一批租约已过期的 Task，并递增 recovery_generation。
-- waiting 不在候选内：等待审批的任务由决策/超时 sweeper 驱动恢复，
-- 不靠 lease 过期（否则审批等待期会被误判为僵死重跑）。
-- 参数：$1=now, $2=claim_until, $3=limit
WITH candidates AS (
    SELECT t.id
    FROM tasks AS t
    LEFT JOIN task_leases AS l ON l.task_id = t.id::text
    WHERE t.status IN ('running', 'paused')
      AND (l.task_id IS NULL OR l.expires_at < $1)
      AND (
          t.recovery_claimed_until IS NULL
          OR t.recovery_claimed_until <= $1
      )
    ORDER BY t.updated_at ASC, t.id ASC
    FOR UPDATE OF t SKIP LOCKED
    LIMIT $3
), claimed AS (
    UPDATE tasks AS t
    SET recovery_generation = t.recovery_generation + 1,
        recovery_claimed_until = $2,
        updated_at = $1
    FROM candidates AS c
    WHERE t.id = c.id
    RETURNING t.id AS task_id,
              t.tenant_id,
              t.session_id,
              t.recovery_generation AS generation
)
SELECT task_id, tenant_id, session_id, generation
FROM claimed;
