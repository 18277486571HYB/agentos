-- 新增或更新 Task（幂等 upsert）
-- 参数：$1=id, $2=tenant_id, $3=session_id, $4=agent_run_id, $5=status,
--       $6=input_message, $7=output_message, $8=error_message,
--       $9=lease_id, $10=metadata, $11=created_at, $12=updated_at, $13=finished_at
INSERT INTO tasks (id, tenant_id, session_id, agent_run_id, status,
                   input_message, output_message, error_message,
                   lease_id, metadata, created_at, updated_at, finished_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, $11, $12, $13)
ON CONFLICT (id) DO UPDATE
    SET agent_run_id   = EXCLUDED.agent_run_id,
        status         = EXCLUDED.status,
        output_message = EXCLUDED.output_message,
        error_message  = EXCLUDED.error_message,
        lease_id       = EXCLUDED.lease_id,
        metadata       = EXCLUDED.metadata,
        updated_at     = EXCLUDED.updated_at,
        finished_at    = EXCLUDED.finished_at
RETURNING id, tenant_id, session_id, agent_run_id, status,
          input_message, output_message, error_message,
          lease_id, metadata, created_at, updated_at, finished_at;
