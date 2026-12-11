-- tenant_credentials 与 sandbox_execution_audits：企业级加密沙箱凭证与安全审计表。
--
-- 安全设计：
-- 1. tenant_credentials 仅落盘 AES-256-GCM 信封加密后的 ciphertext / wrapped_dek 及 nonce，
--    明文密钥绝不入库。
-- 2. sandbox_execution_audits 为 append-only 审计事实（记录外联域名、脱敏次数、是否已
--    Crypto-Shredding 擦除、运行时类型与耗时）。
-- 3. RLS：两张表均启用严格 fail-closed 租户隔离。

CREATE TABLE IF NOT EXISTS tenant_credentials (
    id             UUID         PRIMARY KEY,
    tenant_id      VARCHAR(128) NOT NULL,
    name           VARCHAR(128) NOT NULL,
    description    TEXT         NOT NULL DEFAULT '',
    allowed_hosts  TEXT[]       NOT NULL,
    injection_mode VARCHAR(16)  NOT NULL DEFAULT 'bearer',
    header_name    VARCHAR(128) NOT NULL DEFAULT 'Authorization',
    ciphertext     BYTEA        NOT NULL,
    nonce          BYTEA        NOT NULL,
    wrapped_dek    BYTEA        NOT NULL,
    dek_nonce      BYTEA        NOT NULL,
    key_version    INTEGER      NOT NULL DEFAULT 1,
    status         VARCHAR(16)  NOT NULL DEFAULT 'active',
    created_by     VARCHAR(256) NOT NULL DEFAULT '',
    created_at     TIMESTAMPTZ  NOT NULL,
    updated_at     TIMESTAMPTZ  NOT NULL,
    UNIQUE (tenant_id, name),
    CHECK (injection_mode IN ('bearer', 'header', 'basic', 'query')),
    CHECK (status IN ('active', 'revoked')),
    CHECK (key_version >= 1)
);

CREATE INDEX IF NOT EXISTS idx_tenant_credentials_tenant_status
    ON tenant_credentials (tenant_id, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS sandbox_execution_audits (
    id               UUID         PRIMARY KEY,
    tenant_id        VARCHAR(128) NOT NULL,
    user_id          VARCHAR(256) NULL,
    session_id       UUID         NULL,
    task_id          UUID         NULL,
    execution_id     UUID         NOT NULL,
    runtime_kind     VARCHAR(32)  NOT NULL,
    credential_names TEXT[]       NOT NULL DEFAULT '{}',
    egress_hosts     TEXT[]       NOT NULL DEFAULT '{}',
    attachment_count INTEGER      NOT NULL DEFAULT 0,
    redacted_count   INTEGER      NOT NULL DEFAULT 0,
    exit_code        INTEGER      NOT NULL,
    timed_out        BOOLEAN      NOT NULL DEFAULT FALSE,
    shredded         BOOLEAN      NOT NULL DEFAULT TRUE,
    duration_ms      INTEGER      NOT NULL DEFAULT 0,
    created_at       TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_sandbox_audits_tenant_created
    ON sandbox_execution_audits (tenant_id, created_at DESC);

ALTER TABLE tenant_credentials ENABLE ROW LEVEL SECURITY;
ALTER TABLE sandbox_execution_audits ENABLE ROW LEVEL SECURITY;

DO $$
DECLARE
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY['tenant_credentials', 'sandbox_execution_audits']
    LOOP
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', tbl);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I USING (tenant_id = current_setting(''app.tenant_id'', true)) WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))',
            tbl
        );
    END LOOP;
END
$$;
