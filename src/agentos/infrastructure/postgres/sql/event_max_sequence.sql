-- 获取 session 当前最大 sequence。
-- 调用方必须先锁定 sessions 对应行，再在同一事务内执行 SELECT + INSERT。
-- 参数：$1=session_id
SELECT COALESCE(MAX(sequence), 0) AS max_seq
FROM agent_events
WHERE session_id = $1;
