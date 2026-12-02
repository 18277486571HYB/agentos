-- 0014：chat-auth 授权快照本地副本
-- 只保存 AgentOS 执行面所需的用户-权限展开结果，不把角色定义复制成运行时事实源。
-- state 主键是 (tenant_id, system_code)：同一个租户未来可能接入多个业务系统，
-- 单列 tenant_id 主键会让第二个 system 覆盖第一个的状态行。
CREATE TABLE IF NOT EXISTS authorization_snapshot_state (
    tenant_id VARCHAR(64) NOT NULL,
    system_code VARCHAR(64) NOT NULL,
    version BIGINT NOT NULL,
    synced_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(32) NOT NULL DEFAULT 'READY',
    PRIMARY KEY (tenant_id, system_code)
);

CREATE TABLE IF NOT EXISTS authorization_snapshot_grants (
    tenant_id VARCHAR(64) NOT NULL,
    system_code VARCHAR(64) NOT NULL,
    user_id VARCHAR(64) NOT NULL,
    permission_code VARCHAR(128) NOT NULL,
    snapshot_version BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (tenant_id, system_code, user_id, permission_code)
);

CREATE INDEX IF NOT EXISTS idx_authorization_snapshot_grants_lookup
    ON authorization_snapshot_grants (tenant_id, system_code, user_id, permission_code);

ALTER TABLE authorization_snapshot_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE authorization_snapshot_grants ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation ON authorization_snapshot_state;
CREATE POLICY tenant_isolation ON authorization_snapshot_state
    USING (tenant_id = current_setting('app.tenant_id', true));

DROP POLICY IF EXISTS tenant_isolation ON authorization_snapshot_grants;
CREATE POLICY tenant_isolation ON authorization_snapshot_grants
    USING (tenant_id = current_setting('app.tenant_id', true));
