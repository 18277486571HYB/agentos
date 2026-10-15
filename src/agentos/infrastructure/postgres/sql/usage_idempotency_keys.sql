-- 幂等键表:claim 计费事实的「锁」。
-- 不分区(原因:ON CONFLICT 仲裁要求唯一约束可全局检测,分区后重试行落不同分区
-- 会绕过检测)。保留 90 天(可配),由 PartitionMaintenance 分批 DELETE。
-- 参数:无
CREATE TABLE IF NOT EXISTS usage_idempotency_keys (
    tenant_id      VARCHAR(128) NOT NULL,
    correlation_id VARCHAR(256) NOT NULL,
    category       VARCHAR(64)  NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, correlation_id, category)
);
