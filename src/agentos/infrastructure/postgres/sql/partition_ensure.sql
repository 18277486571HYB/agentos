-- 分区维护:确保 agent_events / usage_records 的「当月 + 未来 2 月」分区存在。
-- 幂等:CREATE TABLE IF NOT EXISTS,已存在的分区跳过。
-- 运行期可配置的预建月数由 PartitionMaintenance 任务以参数化形式执行;
-- 本文件供迁移/冷启动使用,固定预建 2 月。
DO $$
DECLARE
    m INT;
    month_start DATE;
    part_suffix TEXT;
BEGIN
    FOR m IN 0 .. 2 LOOP
        month_start := date_trunc('month', now())::date + (m || ' months')::interval;
        part_suffix := to_char(month_start, 'YYYY_MM');
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS agent_events_%s PARTITION OF agent_events FOR VALUES FROM (%L) TO (%L)',
            part_suffix, month_start, month_start + INTERVAL '1 month'
        );
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS usage_records_%s PARTITION OF usage_records FOR VALUES FROM (%L) TO (%L)',
            part_suffix, month_start, month_start + INTERVAL '1 month'
        );
    END LOOP;
END
$$;
