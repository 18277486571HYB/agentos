-- 平台管理：分页列出指定租户的 Task，按 created_at 降序
-- 参数：$1=tenant_id, $2=status（NULL=不过滤）, $3=session_id（NULL=不过滤）,
--       $4=limit, $5=offset
-- input/output 消息在库端截断为预览（≤200 字符），避免大消息整体出库
SELECT id, session_id, agent_run_id, status,
       left(input_message, 200) AS input_preview,
       left(output_message, 200) AS output_preview,
       error_message,
       created_at, updated_at, finished_at,
       count(*) OVER ()::bigint AS total_count
FROM tasks
WHERE tenant_id = $1
  AND ($2::text IS NULL OR status = $2)
  AND ($3::uuid IS NULL OR session_id = $3)
ORDER BY created_at DESC
LIMIT $4 OFFSET $5;
