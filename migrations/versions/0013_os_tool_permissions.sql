-- 0013：AgentOS 自有工具权限（OS 基座权限 V1）。
--
-- 背景：平台内置工具里有内部日志、内部数据源一类能力，普通用户不应拿到。
-- 在此之前「谁能用哪个工具」没有任何一处校验——会话配置里的 tool_names
-- 从 HTTP 一路到运行时无人拦截，用户自选即可调用。本迁移引入 OS 基座自己
-- 的权限模型（与 chat-auth 的业务权限无关，AgentOS 自存自管自执行）。
--
-- 判定：工具可用 =
--   ① tool_registry.status = 'active'
--   ∧ ② 未被本租户下线（tool_tenant_overrides 无行）
--   ∧ ( ③ visibility = 'public' ∨ ④ os_tool_grants 存在 (tenant_id,user_id,tool_name) )
-- 默认拒绝：internal 工具无授权行即不可见、不可用。
--
-- 授权键用 tool_name 而不是 tool_id：工具版本升级会新增行、内置工具重同步
-- 也可能换 id，按名字授权才不会莫名其妙失效；跨租户引用平台工具时也没有
-- 外键约束问题。visibility 落在 tool_registry 行上随工具清单一起管理。

ALTER TABLE tool_registry
    ADD COLUMN IF NOT EXISTS visibility VARCHAR(16) NOT NULL DEFAULT 'public';

-- 存量工具一律 public：本迁移上线不改变任何现有行为，管理员再把敏感工具
-- 显式改成 internal 收权。
ALTER TABLE tool_registry DROP CONSTRAINT IF EXISTS tool_registry_visibility_check;
ALTER TABLE tool_registry
    ADD CONSTRAINT tool_registry_visibility_check
    CHECK (visibility IN ('public', 'internal'));

CREATE INDEX IF NOT EXISTS idx_tool_registry_tenant_visibility
    ON tool_registry (tenant_id, visibility);

-- 用户 × 工具授权：仅对 visibility='internal' 的工具生效。
CREATE TABLE IF NOT EXISTS os_tool_grants (
    tenant_id  VARCHAR(128) NOT NULL,
    user_id    VARCHAR(256) NOT NULL,
    tool_name  VARCHAR(256) NOT NULL,
    granted_by VARCHAR(256) NOT NULL DEFAULT '',
    reason     TEXT         NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, user_id, tool_name),
    -- 平台哨兵租户没有「按用户授权」的概念，它的工具对租户是可见性来源。
    CONSTRAINT os_tool_grants_tenant_check CHECK (tenant_id <> '__platform__')
);

CREATE INDEX IF NOT EXISTS idx_os_tool_grants_tenant_tool
    ON os_tool_grants (tenant_id, tool_name);

-- 授权与可见性变更审计：append-only，记录操作者、前后值与原因。
CREATE TABLE IF NOT EXISTS os_tool_grant_audit (
    id         BIGSERIAL    PRIMARY KEY,
    tenant_id  VARCHAR(128) NOT NULL,
    tool_name  VARCHAR(256) NOT NULL,
    user_id    VARCHAR(256) NOT NULL DEFAULT '',
    action     VARCHAR(16)  NOT NULL,
    old_value  JSONB        NULL,
    new_value  JSONB        NULL,
    actor      VARCHAR(256) NOT NULL DEFAULT '',
    reason     TEXT         NOT NULL DEFAULT '',
    changed_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT os_tool_grant_audit_action_check
        CHECK (action IN ('grant', 'revoke', 'visibility'))
);

CREATE INDEX IF NOT EXISTS idx_os_tool_grant_audit_tenant_tool
    ON os_tool_grant_audit (tenant_id, tool_name, changed_at DESC);

ALTER TABLE os_tool_grants ENABLE ROW LEVEL SECURITY;
ALTER TABLE os_tool_grant_audit ENABLE ROW LEVEL SECURITY;

-- 与其它租户表一致：只允许本租户行（读写都校验）。
DROP POLICY IF EXISTS tenant_isolation ON os_tool_grants;
CREATE POLICY tenant_isolation ON os_tool_grants
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

DROP POLICY IF EXISTS tenant_isolation ON os_tool_grant_audit;
CREATE POLICY tenant_isolation ON os_tool_grant_audit
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
