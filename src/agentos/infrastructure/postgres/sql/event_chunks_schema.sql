-- agent_event_chunks：Event Chunk Chain（单个长事件内部的内容连续性）。
--
-- 职责：
-- 1. 保存超过 chunk_threshold_tokens 的事件切分结果：Chunk 正文、在原始
--    content 中的字符偏移、同一事件内的前后 Chunk 指针。
-- 2. chunk_id 为确定性 UUIDv5（租户 + 事件 + 序号 + content_hash），
--    同一事件按同一 chunker_version 重建时 ID 稳定，重复投递不产生重复行。
-- 3. chunker_version 记录切分算法与参数，版本变化时整事件替换（先删后插）。
-- 4. 短事件不切分、不落本表（作为 Event Search Document 直接检索）；摘要
--    事件（CONTEXT_COMPACTED）也不进入 Chunker。
--
-- 说明：
-- - 纯租户数据，RLS 与普通业务表同口径（本租户读写，fail-closed）。
-- - 全部 IF NOT EXISTS，重复执行安全。

CREATE TABLE IF NOT EXISTS agent_event_chunks (
    tenant_id        VARCHAR(128) NOT NULL,
    session_id       UUID         NOT NULL,
    chunk_id         UUID         NOT NULL,
    source_event_id  UUID         NOT NULL,
    source_sequence  BIGINT       NOT NULL,
    chunk_index      INTEGER      NOT NULL,
    prev_chunk_id    UUID         NULL,
    next_chunk_id    UUID         NULL,
    start_offset     INTEGER      NOT NULL,
    end_offset       INTEGER      NOT NULL,
    content          TEXT         NOT NULL,
    content_hash     VARCHAR(64)  NOT NULL,
    chunker_version  VARCHAR(128) NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, chunk_id),
    UNIQUE (tenant_id, source_event_id, chunk_index),
    CHECK (start_offset >= 0 AND end_offset > start_offset)
);

-- 同一事件的整事件替换（先删后插）与 Chunk 链式读取。
CREATE INDEX IF NOT EXISTS idx_event_chunks_source
    ON agent_event_chunks (tenant_id, source_event_id, chunk_index);

-- 按会话回溯：重建索引 / 链式读取时确认来源事件归属。
CREATE INDEX IF NOT EXISTS idx_event_chunks_session
    ON agent_event_chunks (tenant_id, session_id, source_sequence);

ALTER TABLE agent_event_chunks ENABLE ROW LEVEL SECURITY;

DO $$
BEGIN
    EXECUTE 'DROP POLICY IF EXISTS tenant_isolation ON agent_event_chunks';
    EXECUTE 'CREATE POLICY tenant_isolation ON agent_event_chunks '
            'USING (tenant_id = current_setting(''app.tenant_id'', true)) '
            'WITH CHECK (tenant_id = current_setting(''app.tenant_id'', true))';
END
$$;
