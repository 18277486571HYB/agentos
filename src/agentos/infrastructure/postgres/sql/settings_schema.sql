-- 平台设置表：租户可变配置的权威存储。
--
-- 语义：
-- - tenant_id='*' 表示平台全局默认；真实租户行是对全局默认的覆盖。
-- - 解析顺序：租户覆盖 → 全局默认 → Catalog 默认（Catalog 在代码内，不落库）。
-- - 这里只存「可变设置」；附件的类型清单属于 Catalog，写死在代码里，不进本表。
-- - version 单调递增，供 PUT 的乐观并发（If-Match）使用。
-- - updated_by 记录变更者，用于多租户审计。
CREATE TABLE IF NOT EXISTS agent_settings (
    tenant_id  VARCHAR(128) NOT NULL,
    key        VARCHAR(256) NOT NULL,
    value      JSONB        NOT NULL,
    version    BIGINT       NOT NULL DEFAULT 1,
    updated_by VARCHAR(256) NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, key)
);

-- ── agent_settings_audit ────────────────────────────────────────────────────
-- 设置变更审计表：append-only，只插入不更新。记录每次写入的前后值与操作者，
-- 满足「每次写入必须记录审计决策」的不可妥协规则。
CREATE TABLE IF NOT EXISTS agent_settings_audit (
    id         BIGSERIAL    PRIMARY KEY,
    tenant_id  VARCHAR(128) NOT NULL,
    key        VARCHAR(256) NOT NULL,
    old_value  JSONB        NULL,
    new_value  JSONB        NOT NULL,
    actor      VARCHAR(256) NOT NULL DEFAULT '',
    version    BIGINT       NOT NULL DEFAULT 1,
    changed_at TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agent_settings_audit_tenant_key
    ON agent_settings_audit (tenant_id, key, changed_at DESC);
