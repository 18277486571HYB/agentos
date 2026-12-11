-- 0028：跨会话长期记忆（Long-Term Memory）。
--
-- 职责：
-- 1. 新建 long_term_memories 表：支持 user（用户级）与 tenant（租户级）两级
--    跨会话长期记忆，含唯一活跃键 idx_long_term_memories_active_key 以支撑幂等覆盖。
-- 2. RLS：与普通业务表同口径（本租户读写，fail-closed）。
--
-- 回滚 / forward-fix：
-- - DROP TABLE IF EXISTS long_term_memories; 即可回滚本迁移。
-- - 全部使用 IF NOT EXISTS / DROP POLICY IF EXISTS，重复执行安全。

\i src/agentos/infrastructure/postgres/sql/memories_schema.sql
