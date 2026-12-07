-- 0026：Event Chain 导航投影（历史检索与事件链改造，阶段一）。
--
-- 职责：
-- 1. 新建 agent_event_navigation：原始事件的前后导航关系。
--    与 agent_events（append-only 事实源）分离，避免回写不可变事实；
--    由 EventStore.append 在同一事务内维护。
-- 2. 派生事件（CONTEXT_COMPACTED / USAGE_RECORDED / MODEL_STREAM_DELTA /
--    RETRY）不进入导航表，链上相邻节点的 sequence 允许不连续。
-- 3. RLS：与普通业务表同口径（本租户读写，fail-closed）。
--
-- 回滚 / forward-fix：
-- - 表删除即回滚（导航投影可从 agent_events 按同一策略重建，无外部消费方）。
-- - 全部使用 IF NOT EXISTS / IF EXISTS，重复执行安全。

\i src/agentos/infrastructure/postgres/sql/event_navigation_schema.sql
