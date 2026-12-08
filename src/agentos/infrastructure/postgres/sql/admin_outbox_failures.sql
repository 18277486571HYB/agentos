-- 平台管理：只读聚合 Outbox 失败终态（数据库 DLQ）的原因分布
-- 参数：$1=limit（INTEGER）
SELECT
    topic,
    COALESCE(NULLIF(left(failure_reason, 240), ''), NULLIF(left(last_error, 240), ''), '未知失败原因')
                                                                       AS failure_reason,
    COUNT(*)::bigint                                                   AS failed_count,
    MAX(failed_at)                                                     AS last_failed_at
FROM outbox
WHERE failed_at IS NOT NULL
GROUP BY topic,
         COALESCE(NULLIF(left(failure_reason, 240), ''), NULLIF(left(last_error, 240), ''), '未知失败原因')
ORDER BY failed_count DESC, last_failed_at DESC
LIMIT $1;
