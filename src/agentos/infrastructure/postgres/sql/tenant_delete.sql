-- 永久删除租户注册行（不可恢复）
-- 只由「租户永久删除」流程调用，调用方必须先确认租户已是 deleted 状态，
-- 并已删除其专属库。返回受影响行数：0 表示注册行已不存在。
-- 参数：$1=id
DELETE FROM tenants
 WHERE id = $1
RETURNING 1;
