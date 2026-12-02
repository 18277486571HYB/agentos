-- 0016：授权快照补充数据可见范围（subjects）
-- chat-auth 把「账号 → 可见部门集合」算好后随快照下发；AgentOS 只做执行，
-- 不重新实现「多角色取并集 / ALL 优先 / 部门树展开」，避免两侧判定漂移。
CREATE TABLE IF NOT EXISTS authorization_snapshot_subjects (
    tenant_id        VARCHAR(64) NOT NULL,
    system_code      VARCHAR(64) NOT NULL,
    user_id          VARCHAR(64) NOT NULL,
    dept_id          VARCHAR(64),
    unrestricted     BOOLEAN     NOT NULL DEFAULT FALSE,
    include_self     BOOLEAN     NOT NULL DEFAULT FALSE,
    snapshot_version BIGINT      NOT NULL,
    PRIMARY KEY (tenant_id, system_code, user_id)
);

CREATE TABLE IF NOT EXISTS authorization_snapshot_subject_depts (
    tenant_id        VARCHAR(64) NOT NULL,
    system_code      VARCHAR(64) NOT NULL,
    user_id          VARCHAR(64) NOT NULL,
    dept_id          VARCHAR(64) NOT NULL,
    snapshot_version BIGINT      NOT NULL,
    PRIMARY KEY (tenant_id, system_code, user_id, dept_id)
);

CREATE INDEX IF NOT EXISTS idx_authorization_snapshot_subject_depts_lookup
    ON authorization_snapshot_subject_depts (tenant_id, system_code, dept_id);

ALTER TABLE authorization_snapshot_subjects ENABLE ROW LEVEL SECURITY;
ALTER TABLE authorization_snapshot_subject_depts ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS tenant_isolation ON authorization_snapshot_subjects;
CREATE POLICY tenant_isolation ON authorization_snapshot_subjects
    USING (tenant_id = current_setting('app.tenant_id', true));

DROP POLICY IF EXISTS tenant_isolation ON authorization_snapshot_subject_depts;
CREATE POLICY tenant_isolation ON authorization_snapshot_subject_depts
    USING (tenant_id = current_setting('app.tenant_id', true));
