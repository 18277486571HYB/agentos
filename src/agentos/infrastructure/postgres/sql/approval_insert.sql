-- 新增或更新 Approval（幂等 upsert）
-- 参数：$1=id, $2=tenant_id, $3=task_id, $4=run_id, $5=step_id, $6=prompt,
--       $7=status, $8=expires_at, $9=decided_by, $10=decision_reason,
--       $11=metadata, $12=created_at, $13=updated_at, $14=tool_call_id
INSERT INTO approvals (id, tenant_id, task_id, run_id, step_id, prompt,
                        status, expires_at, decided_by, decision_reason,
                        metadata, created_at, updated_at, tool_call_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12, $13, $14)
ON CONFLICT (id) DO UPDATE
    SET status          = EXCLUDED.status,
        decided_by      = EXCLUDED.decided_by,
        decision_reason = EXCLUDED.decision_reason,
        metadata        = EXCLUDED.metadata,
        updated_at      = EXCLUDED.updated_at
RETURNING id, tenant_id, task_id, run_id, step_id, prompt, status,
          expires_at, decided_by, decision_reason, metadata, created_at, updated_at,
          tool_call_id;
