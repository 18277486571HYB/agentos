-- 0012：租户级工具下线覆盖。
--
-- 背景：平台内置工具在所有租户共享同一行（tenant_id='__platform__'）。若租户
-- 下线时直接改这行的 status，单库部署下会波及所有租户；启用 RLS 后租户角色
-- 也根本无权写 __platform__ 行（WITH CHECK 拒绝）。因此租户的上下线决定落在
-- 独立的覆盖表上：该租户命中一行即视为已下线，删除行即恢复。
--
-- 语义：覆盖只能「下线」，不能把平台已全局下线的工具重新打开，避免租户绕过
-- 平台的统一管控。工具 schema 与描述始终以 tool_registry 行为准，覆盖表不复制。

CREATE TABLE IF NOT EXISTS tool_tenant_overrides (
    tenant_id  VARCHAR(128) NOT NULL,
    tool_id    UUID         NOT NULL REFERENCES tool_registry (id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, tool_id),
    -- 平台哨兵租户没有「覆盖」概念：它改的就是共享行本身。
    CONSTRAINT tool_tenant_overrides_tenant_check CHECK (tenant_id <> '__platform__')
);

CREATE INDEX IF NOT EXISTS idx_tool_tenant_overrides_tool
    ON tool_tenant_overrides (tool_id);

ALTER TABLE tool_tenant_overrides ENABLE ROW LEVEL SECURITY;

-- 与其它租户表一致：只允许本租户行（读写都校验）。
DROP POLICY IF EXISTS tenant_isolation ON tool_tenant_overrides;
CREATE POLICY tenant_isolation ON tool_tenant_overrides
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
