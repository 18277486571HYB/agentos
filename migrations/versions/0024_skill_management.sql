-- 0024：Skill 管理底座。
--
-- 职责：
-- 1. 补齐 skills 表的治理字段：content_hash（包完整性锚点）、source
--    （upload / platform_sync）、created_by（审计）。skills 表本身由
--    schema.sql 建表（含 RLS），迁移只做增量补列，存量库可直接执行。
-- 2. 新建 skill_resources：Skill 的附属文本资源（references / assets）。
--    Skill 正文可引用参考资料，模型经 skills.read_resource 按需读取；
--    内容与 (skill_id, path) 唯一约束保证同一资源只有一份。
-- 3. RLS：skill_resources 与 skills 同口径——本租户读写、平台
--    __platform__ 行对所有租户可读（平台 Skill 传播的租户库副本按
--    __platform__ 归主，租户侧只读）。
--
-- 回滚 / forward-fix：
-- - 新增列可保留不删（NULL/默认值兼容旧代码）；
-- - skill_resources 删除即回滚（无外部消费方）；外键 CASCADE 挂在 skills 上。
-- - 全部使用 IF NOT EXISTS / IF EXISTS，重复执行安全。

-- ── 1. skills 治理字段 ──────────────────────────────────────────────────────

ALTER TABLE skills ADD COLUMN IF NOT EXISTS content_hash VARCHAR(128) NOT NULL DEFAULT '';
ALTER TABLE skills ADD COLUMN IF NOT EXISTS source VARCHAR(32) NOT NULL DEFAULT 'upload';
ALTER TABLE skills ADD COLUMN IF NOT EXISTS created_by VARCHAR(256);

-- ── 2. skill_resources ─────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS skill_resources (
    id           UUID         PRIMARY KEY,
    skill_id     UUID         NOT NULL REFERENCES skills(id) ON DELETE CASCADE,
    tenant_id    VARCHAR(128) NOT NULL,
    path         TEXT         NOT NULL,
    content      TEXT         NOT NULL,
    content_hash VARCHAR(128) NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL,
    UNIQUE (skill_id, path)
);

CREATE INDEX IF NOT EXISTS idx_skill_resources_tenant
    ON skill_resources (tenant_id, skill_id);

-- ── 3. RLS ─────────────────────────────────────────────────────────────────

ALTER TABLE skill_resources ENABLE ROW LEVEL SECURITY;

-- 本租户可读写 + 平台 __platform__ 行可读（与 skills / tool_registry 同口径）。
DO $$
BEGIN
    EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I', 'skill_resources');
    EXECUTE format(
        'CREATE POLICY tenant_isolation ON %I '
        'USING (tenant_id = current_setting(''app.tenant_id'', true) OR tenant_id = ''__platform__'') '
        'WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))',
        'skill_resources'
    );
END
$$;
