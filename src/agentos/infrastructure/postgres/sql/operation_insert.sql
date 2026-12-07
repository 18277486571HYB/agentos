-- 新增或更新 Operation（幂等 upsert，带终态保护）
-- INSERT 时写入全部字段；
-- ON CONFLICT 仅在当前仍为 pending 时更新可变字段（status / result_summary / resolved_at），
-- 禁止将已进入终态（success / failed / unknown）的账本回写或覆盖，与 OperationStatus 状态机一致；
-- 不覆盖 category / intent / created_at，保证意图字段不被改写。
-- 参数：$1=operation_id, $2=tenant_id, $3=category, $4=intent, $5=status,
--       $6=result_summary, $7=metadata, $8=created_at, $9=resolved_at
INSERT INTO operations (operation_id, tenant_id, category, intent, status,
                         result_summary, metadata, created_at, resolved_at)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9)
ON CONFLICT (operation_id, tenant_id) DO UPDATE
    SET status         = EXCLUDED.status,
        result_summary = EXCLUDED.result_summary,
        resolved_at    = EXCLUDED.resolved_at
    WHERE operations.status = 'pending'
RETURNING operation_id, tenant_id, category, intent, status,
          result_summary, metadata, created_at, resolved_at;
