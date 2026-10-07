-- 锁定一个 Session 行，确保同一 Session 的事件 sequence 分配和任务准入串行化。
-- 参数：$1=session_id, $2=tenant_id
SELECT id
FROM sessions
WHERE id = $1
  AND tenant_id = $2
FOR UPDATE;
