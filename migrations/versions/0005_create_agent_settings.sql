-- 0005：新增平台可变设置表与设置变更审计表。
--
-- 兼容性：
-- - 纯增量 DDL（CREATE TABLE IF NOT EXISTS / CREATE INDEX IF NOT EXISTS），
--   不修改任何既有表、列或约束；旧 Worker 不感知该表，可与之并行运行。
-- - 新 Worker/API 在表缺失时会因设置读取失败而拒绝服务，因此必须先执行本迁移。
--
-- 回滚：
-- - 本迁移不提供降级（不删除数据）。如需回滚，停止新版本进程后：
--   DROP TABLE IF EXISTS agent_settings_audit;
--   DROP TABLE IF EXISTS agent_settings;
--   回滚会丢失全部运行期设置与审计记录；回滚前必须备份两张表。
--
-- forward-fix：
-- - 若需修正索引或约束，追加 0006 及之后的迁移，不得就地修改本文件。

\i src/agentos/infrastructure/postgres/sql/settings_schema.sql
