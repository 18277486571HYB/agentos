-- 追加 AgentEvent；sequence 在同一事务内计算后传入，UNIQUE(session_id, sequence) 防并发乱序。
-- 参数：$1=id, $2=tenant_id, $3=session_id, $4=task_id, $5=event_type,
--       $6=payload, $7=schema_version, $8=sequence, $9=step_index,
--       $10=correlation_id, $11=occurred_at
INSERT INTO agent_events (id, tenant_id, session_id, task_id, event_type,
                           payload, schema_version, sequence, step_index,
                           correlation_id, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11)
RETURNING id, tenant_id, session_id, task_id, event_type,
          payload, schema_version, sequence, step_index,
          correlation_id, occurred_at;
