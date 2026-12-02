-- 0015：plugins 权限列改名，与统一权限模型对齐。
-- 插件工具与内置工具现在都只用一个字段表达「调用该 AgentOS 能力所需的用户权限」，
-- 旧的 required_scopes 命名会让人误以为这是下游凭据 scope。
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'plugins'
          AND column_name = 'required_scopes'
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'plugins'
          AND column_name = 'required_permissions'
    ) THEN
        ALTER TABLE plugins RENAME COLUMN required_scopes TO required_permissions;
    END IF;
END
$$;
