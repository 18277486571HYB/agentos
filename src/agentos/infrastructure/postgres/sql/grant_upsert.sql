-- 授予某用户使用某个内部工具的权限（幂等；重复授予只刷新操作人与原因）
-- 授权键是工具名而非 id：版本升级或内置工具重同步换 id 时授权不会失效。
-- 参数：$1=tenant_id, $2=user_id, $3=tool_name, $4=granted_by, $5=reason
INSERT INTO os_tool_grants (tenant_id, user_id, tool_name, granted_by, reason)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (tenant_id, user_id, tool_name) DO UPDATE
    SET granted_by = EXCLUDED.granted_by,
        reason     = EXCLUDED.reason;
