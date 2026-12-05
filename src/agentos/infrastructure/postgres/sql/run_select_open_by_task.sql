-- 查找 Task 下尚未终态的 AgentRun（恢复续跑时复用它，而不是新建）。
-- 审批挂起时 Run 刻意保持非终态；重投后若再新建 Run，旧 Run 会永久停在
-- pending，形成僵尸记录，且「一条 Task 一条 Run」的语义被破坏。
-- 参数：$1=tenant_id, $2=task_id
SELECT id, tenant_id, agent_id, status, metadata, created_at, updated_at, finished_at
FROM agent_runs
WHERE tenant_id = $1
  AND metadata->>'task_id' = $2
  AND status IN ('pending', 'running')
ORDER BY created_at DESC
LIMIT 1;
