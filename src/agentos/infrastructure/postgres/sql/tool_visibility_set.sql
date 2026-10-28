-- 调整工具可见范围（public/internal）
-- 按 (tenant_id, name) 更新该租户下同名工具的全部版本，保证判定时不会因
-- 版本回退导致同一名字在 public/internal 之间摇摆。
-- visibility 刻意不参与 tool_upsert.sql 的 DO UPDATE，改可见性只能走本语句。
-- 返回受影响行数：0 表示该租户下没有这个工具。
-- 参数：$1=tenant_id, $2=name, $3=visibility
WITH updated AS (
    UPDATE tool_registry
       SET visibility = $3,
           updated_at = now()
     WHERE tenant_id = $1
       AND name = $2
    RETURNING 1
)
SELECT count(*) FROM updated;
