-- 获取 session 当前最大 sequence，用于 EventStore 在写入前计算下一序号。
-- 调用方须在同一事务内完成 SELECT + INSERT，保证 sequence 单调。
-- 参数：$1=session_id
SELECT COALESCE(MAX(sequence), 0) AS max_seq
FROM agent_events
WHERE session_id = $1;
