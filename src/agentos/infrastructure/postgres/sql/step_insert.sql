-- 插入一条新的 agent_steps 记录
-- 参数顺序：$1=id, $2=run_id, $3=tenant_id, $4=step_index, $5=status, $6=created_at, $7=input_data
INSERT INTO agent_steps (id, run_id, tenant_id, step_index, status, created_at, input_data)
VALUES ($1, $2, $3, $4, $5, $6, $7)
RETURNING id, run_id, tenant_id, step_index, status, created_at, finished_at,
          input_data, output_data, error_message;
