-- 0020：删除 os_tool_grants 与 tool_registry.visibility
-- 这两者是同一件事的第三套机制：
--   · 工具上下架：tool_registry.status / tool_tenant_overrides
--   · 谁能用：权限码（chat-auth 配置）、工具的角色/部门范围
-- os_tool_grants 是「逐个用户授权」，与 chat-auth 的角色模型重复；
-- visibility='internal' 只在 os_tool_grants 有意义的语境下才有意义。
-- 存量数据核对：全部租户库 os_tool_grants 为 0 行，无 internal 工具。
DROP TABLE IF EXISTS os_tool_grants;

ALTER TABLE tool_registry DROP CONSTRAINT IF EXISTS tool_registry_visibility_check;
ALTER TABLE tool_registry DROP COLUMN IF EXISTS visibility;
