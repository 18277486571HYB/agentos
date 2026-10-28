-- 撤销某用户对某个工具的授权（幂等）
-- 返回受影响行数：0 表示本来就没有该授权，调用方可据此区分「撤销成功」与「无此授权」。
-- 参数：$1=tenant_id, $2=user_id, $3=tool_name
WITH removed AS (
    DELETE FROM os_tool_grants
     WHERE tenant_id = $1
       AND user_id = $2
       AND tool_name = $3
    RETURNING 1
)
SELECT count(*) FROM removed;
