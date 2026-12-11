-- 0030：新增企业级加密沙箱托管凭证表（tenant_credentials）与安全审计表（sandbox_execution_audits）。
-- 回滚说明（如需回退）：
--   DROP TABLE IF EXISTS sandbox_execution_audits;
--   DROP TABLE IF EXISTS tenant_credentials;

\i src/agentos/infrastructure/postgres/sql/sandbox_schema.sql
