-- 0027：Event Chunk Chain（历史检索与事件链改造，阶段二）。
--
-- 职责：
-- 1. 新建 agent_event_chunks：超过 token 阈值的单个事件在内部切分后的
--    Chunk 正文、原始字符偏移与同事件内前后指针。
-- 2. chunk_id 为确定性 UUIDv5，chunker_version 记录切分口径；同一事件
--    重建时按事件整体替换，重复投递幂等。
-- 3. RLS：与普通业务表同口径（本租户读写，fail-closed）。
--
-- 回滚 / forward-fix：
-- - 表删除即回滚（Chunk 可由 agent_events 按同一 chunker_version 重建）。
-- - 全部使用 IF NOT EXISTS / IF EXISTS，重复执行安全。

\i src/agentos/infrastructure/postgres/sql/event_chunks_schema.sql
