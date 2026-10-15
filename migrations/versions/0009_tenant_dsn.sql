-- 0009：tenants 表新增 dsn 列（租户专属库 DSN）。
--
-- 用途：全租户独立库部署下，控制库只保存租户注册表；某个租户若使用专属库
-- （大客户独立实例），在此列显式写明 DSN，优先于环境变量模板
-- AGENTOS_TENANT_DATABASE_URL_TEMPLATE。dsn 为 NULL 时回落模板。
--
-- 幂等：列已存在时跳过（schema.sql 已建同列的新库不重复 ALTER）。
--
-- forward-fix：追加 0010+，不得就地修改本文件。

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'tenants'
          AND column_name = 'dsn'
    ) THEN
        ALTER TABLE tenants ADD COLUMN dsn TEXT;
    END IF;
END
$$;
