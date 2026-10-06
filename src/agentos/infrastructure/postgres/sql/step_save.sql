-- 新增或更新一条 agent_steps 记录。
-- 仅允许同一租户更新已有记录，避免 ID 冲突造成跨租户写入。
-- 参数顺序：$1=id, $2=run_id, $3=tenant_id, $4=step_index, $5=status,
--           $6=created_at, $7=finished_at, $8=input_data, $9=output_data,
--           $10=error_message
INSERT INTO agent_steps (
    id, run_id, tenant_id, step_index, status, created_at, finished_at,
    input_data, output_data, error_message
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (id) DO UPDATE SET
    status        = EXCLUDED.status,
    finished_at   = EXCLUDED.finished_at,
    input_data    = EXCLUDED.input_data,
    output_data   = EXCLUDED.output_data,
    error_message = EXCLUDED.error_message
WHERE agent_steps.tenant_id = EXCLUDED.tenant_id
RETURNING id, run_id, tenant_id, step_index, status, created_at, finished_at,
          input_data, output_data, error_message;
