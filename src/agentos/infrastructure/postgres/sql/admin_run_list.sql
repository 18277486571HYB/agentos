-- 平台管理：分页列出指定租户的 AgentRun，按 created_at 降序
-- 参数：$1=tenant_id, $2=status（NULL=不过滤）, $3=session_id（NULL=不过滤）,
--       $4=limit, $5=offset
-- agent_runs 表没有 session_id 列：经 tasks.agent_run_id 关联过滤
-- （运行与任务一一对应，EXISTS 子查询不放大行数）
SELECT r.id, r.agent_id, r.status, r.metadata,
       r.created_at, r.updated_at, r.finished_at,
       count(*) OVER ()::bigint AS total_count
FROM agent_runs r
WHERE r.tenant_id = $1
  AND ($2::text IS NULL OR r.status = $2)
  AND ($3::uuid IS NULL OR EXISTS (
        SELECT 1 FROM tasks t
        WHERE t.tenant_id = $1
          AND t.session_id = $3
          AND t.agent_run_id = r.id))
ORDER BY r.created_at DESC
LIMIT $4 OFFSET $5;
