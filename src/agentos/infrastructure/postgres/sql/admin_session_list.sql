-- 平台管理：分页列出指定租户的 Session，按 created_at 降序
-- 参数：$1=tenant_id, $2=status（NULL=不过滤）, $3=limit, $4=offset
-- total_count 为过滤后、分页前的总行数（窗口计数），空页时由调用方取 0
SELECT id, user_id, title, status, created_at, updated_at,
       count(*) OVER ()::bigint AS total_count
FROM sessions
WHERE tenant_id = $1
  AND ($2::text IS NULL OR status = $2)
ORDER BY created_at DESC
LIMIT $3 OFFSET $4;
