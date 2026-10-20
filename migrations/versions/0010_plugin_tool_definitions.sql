-- 0010：plugins 表新增 tool_definitions（上传工具的完整定义）。
--
-- 背景：历史上 plugins.tools 只存工具名，上传方声明的 description /
-- input_schema / risk_level 在写入 PluginManifest 时就丢掉了，导致安装后
-- tool_registry 里的工具没有参数 schema，模型无法构造合法调用。
--
-- 结构：JSONB 数组，每项 {"name", "description", "input_schema", "risk_level"}。
-- 老行保持默认 '[]'，安装时按旧行为退化为「无参数 schema」。
--
-- 幂等：列已存在时跳过（schema.sql 已建同列的新库不重复 ALTER）。
--
-- forward-fix：追加 0011+，不得就地修改本文件。

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'plugins'
          AND column_name = 'tool_definitions'
    ) THEN
        ALTER TABLE plugins
            ADD COLUMN tool_definitions JSONB NOT NULL DEFAULT '[]'::jsonb;
    END IF;
END
$$;
