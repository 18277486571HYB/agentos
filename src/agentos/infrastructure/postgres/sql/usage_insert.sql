-- 追加一条用量记录（append-only，无 upsert，不可覆盖）
-- 幂等：同一 (tenant_id, correlation_id, category) 视为同一次计费事实，
--       重复写入（任务重试/恢复）直接忽略，绝不重复计数。
-- 参数：$1=id, $2=tenant_id, $3=agent_id, $4=session_id, $5=task_id,
--       $6=run_id, $7=category, $8=quantity, $9=model_id,
--       $10=unit_cost_micro_usd, $11=correlation_id, $12=metadata, $13=occurred_at
INSERT INTO usage_records (id, tenant_id, agent_id, session_id, task_id,
                            run_id, category, quantity, model_id,
                            unit_cost_micro_usd, correlation_id, metadata, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13)
ON CONFLICT (tenant_id, correlation_id, category) DO NOTHING;
