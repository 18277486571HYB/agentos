-- 0018：授权快照补充角色编码
-- 与 chat-auth 对齐：角色按应用隔离（app_id），导出的是 role_code 而不是内部 id。
-- 下游按角色判定能力时不需要知道 chat-auth 的角色主键，避免跨系统耦合到内部标识。
CREATE TABLE IF NOT EXISTS authorization_snapshot_subject_roles (
    tenant_id        VARCHAR(64) NOT NULL,
    system_code      VARCHAR(64) NOT NULL,
    user_id          VARCHAR(64) NOT NULL,
    role_code        VARCHAR(128) NOT NULL,
    snapshot_version BIGINT      NOT NULL,
    PRIMARY KEY (tenant_id, system_code, user_id, role_code)
);

CREATE INDEX IF NOT EXISTS idx_authorization_snapshot_subject_roles_lookup
    ON authorization_snapshot_subject_roles (tenant_id, system_code, role_code);

ALTER TABLE authorization_snapshot_subject_roles ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation ON authorization_snapshot_subject_roles;
CREATE POLICY tenant_isolation ON authorization_snapshot_subject_roles
    USING (tenant_id = current_setting('app.tenant_id', true));
