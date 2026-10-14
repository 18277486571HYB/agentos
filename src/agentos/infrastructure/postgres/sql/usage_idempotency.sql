-- 用量记录幂等约束：同一 (tenant_id, correlation_id, category) 只允许一条。
--
-- 背景：usage_records 原以 id (uuid) 作为唯一主键，correlation_id 无唯一约束，
-- 且写入是裸 INSERT。任务重试或崩溃恢复时，同一个 model:{run_id}:step:{n}
-- 会被再次插入，导致 token 与费用被重复计数。
--
-- 语义：correlation_id 标识「同一次计费事实」。唯一索引使其天然幂等，
--       usage_insert.sql 的 ON CONFLICT (tenant_id, correlation_id, category)
--       DO NOTHING 依赖本索引。correlation_id 为 NULL 的行不参与唯一性约束。
--
-- 兼容性：纯增量 DDL；若历史数据已存在重复行，CREATE UNIQUE INDEX 会失败，
--         需先按 (tenant_id, correlation_id, category) 去重（保留最早一行）再建索引。
CREATE UNIQUE INDEX IF NOT EXISTS uq_usage_records_tenant_correlation_category
    ON usage_records (tenant_id, correlation_id, category);
