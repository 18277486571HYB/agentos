-- 0011：tool_registry 新增工具来源标识（内置 / 外部）。
--
-- 背景：内置工具（tenant_id='__platform__'，由 bootstrap 预装）与租户上传插件
-- 产生的工具此前只能靠 tenant_id 反推来源，管理端无法明确区分，也无法针对
-- 「内置工具」单独做上线下线策略。
--
-- 取值：
--   builtin  —— 基座内置工具，随代码发布，升级时由 bootstrap 幂等同步
--   external —— 租户上传插件声明的工具，由插件安装/卸载驱动状态
--
-- 老行按 tenant_id 回填：__platform__ 视为 builtin，其余视为 external。
-- 幂等：列已存在时跳过（schema.sql 已建同列的新库不重复 ALTER）。

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'tool_registry'
          AND column_name = 'origin'
    ) THEN
        ALTER TABLE tool_registry
            ADD COLUMN origin VARCHAR(32) NOT NULL DEFAULT 'external';

        UPDATE tool_registry
           SET origin = 'builtin'
         WHERE tenant_id = '__platform__';

        ALTER TABLE tool_registry
            ADD CONSTRAINT tool_registry_origin_check
            CHECK (origin IN ('builtin', 'external'));
    END IF;
END
$$;

-- 管理端列表按来源 + 状态过滤，补一条复合索引。
CREATE INDEX IF NOT EXISTS idx_tool_registry_tenant_origin_status
    ON tool_registry (tenant_id, origin, status);
