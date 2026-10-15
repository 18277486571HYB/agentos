-- 0007：引入 schema_migrations 版本表与全表 RLS（行级安全）。
--
-- 两个职责：
-- 1. 建立 schema_migrations 版本表（自本迁移起由 scripts/migrate.py 管理）。
-- 2. 为全部含 tenant_id 的业务表启用 ENABLE/FORCE ROW LEVEL SECURITY，
--    并创建 fail-closed 策略（app.tenant_id 未设置或与行不符时不可见）。
--
-- 兼容性：
-- - 纯增量 DDL。策略使用 CREATE POLICY IF NOT EXISTS 不可用（PG 不支持），
--   采用 DROP POLICY IF EXISTS 后 CREATE，重复执行安全。
-- - 超级用户与表所有者默认不受 RLS 约束（FORCE 除外——FORCE 连表所有者也约束，
--    但仍不约束超级用户）。生产环境必须以非超级用户的应用角色连接才会真正生效。
--
-- 回滚：
-- - 对每张表执行 DISABLE ROW LEVEL SECURITY 并 DROP POLICY tenant_isolation；
-- - DROP TABLE IF EXISTS schema_migrations;
--
-- forward-fix：若需调整策略，追加 0008 及之后的迁移，不得就地修改本文件。

-- ── 1. 版本表 ──────────────────────────────────────────────

\i src/agentos/infrastructure/postgres/sql/schema_migrations.sql

-- ── 2/3/4. RLS 策略 ─────────────────────────────────────────

\i src/agentos/infrastructure/postgres/sql/rls_policies.sql
