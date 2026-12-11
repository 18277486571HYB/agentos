-- 0029：Sub-Agent 委派链路与调用树（支持一期 delegate 与二期 spawn/fork/wait）。
--
-- 职责：
-- 1. 新建 subagent_delegations 表与完整调用树索引（root_task_id / parent_task_id / child_task_id）。
-- 2. RLS：与普通业务表同口径（本租户读写，fail-closed）。
--
-- 回滚 / forward-fix：
-- - DROP TABLE IF EXISTS subagent_delegations; 即可回滚本迁移。
-- - 全部使用 IF NOT EXISTS / DROP POLICY IF EXISTS，重复执行安全。

\i src/agentos/infrastructure/postgres/sql/subagents_schema.sql
