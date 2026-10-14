-- 0006：为 usage_records 增加幂等唯一约束。
--
-- 兼容性：
-- - 纯增量 DDL（CREATE UNIQUE INDEX IF NOT EXISTS），不修改任何既有表、列或约束。
-- - 若历史数据已存在 (tenant_id, correlation_id, category) 重复行，建唯一索引会失败；
--   需先保留每个键最早一行、删除其余重复行后再执行本迁移。
--
-- 回滚：
-- - DROP INDEX IF EXISTS uq_usage_records_tenant_correlation_category;
--
-- forward-fix：
-- - 若需修正索引或约束，追加 0007 及之后的迁移，不得就地修改本文件。

\i src/agentos/infrastructure/postgres/sql/usage_idempotency.sql
