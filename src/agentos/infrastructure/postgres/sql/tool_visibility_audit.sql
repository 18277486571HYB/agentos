-- 记录授权 / 撤销 / 可见性变更（append-only）
-- user_id 在可见性变更为空；old_value / new_value 存放变更前后的值，便于回溯。
-- 参数：$1=tenant_id, $2=tool_name, $3=user_id, $4=action,
--       $5=old_value::jsonb, $6=new_value::jsonb, $7=actor, $8=reason
INSERT INTO os_tool_grant_audit (
    tenant_id, tool_name, user_id, action, old_value, new_value, actor, reason
)
VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7, $8);
