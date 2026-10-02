-- 标记 outbox 消息已投递
-- 参数：$1=delivered_at, $2=id
UPDATE outbox
SET delivered_at = $1
WHERE id = $2;
