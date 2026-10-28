-- 调整工具可见范围（public/internal）
-- 更新范围与 grant_authorized_names.sql 的判定范围一致：该租户自有工具与平台内置
-- 工具（tenant_id = '__platform__'）。内置工具只有一行，改动对全部租户生效，
-- 这正是平台管理面「把某个内部工具收起来」的语义；其它租户的插件工具不受影响。
-- 按 name 更新全部版本，保证判定不会因版本回退在 public/internal 之间摇摆。
-- visibility 刻意不参与 tool_upsert.sql 的 DO UPDATE，改可见性只能走本语句。
-- 返回受影响行数：0 表示该租户看不到这个工具。
-- 参数：$1=tenant_id, $2=name, $3=visibility
WITH updated AS (
    UPDATE tool_registry
       SET visibility = $3,
           updated_at = now()
     WHERE tenant_id IN ($1, '__platform__')
       AND name = $2
    RETURNING 1
)
SELECT count(*) FROM updated;
