-- 追加一条用量记录(append-only,无 upsert,不可覆盖)。
-- 幂等由 usage_idempotency_keys 承担:调用方必须先在同一事务内执行
-- usage_idempotency_claim.sql 认领成功,再执行本插入(见 UsageRepository.save)。
-- 参数:$1=id, $2=tenant_id, $3=agent_id, $4=session_id, $5=task_id,
-- $6=run_id, $7=category, $8=quantity, $9=model_id,
-- $10=unit_cost_micro_usd, $11=correlation_id, $12=metadata, $13=occurred_at
INSERT INTO usage_records (id, tenant_id, agent_id, session_id, task_id,
                            run_id, category, quantity, model_id,
                            unit_cost_micro_usd, correlation_id, metadata, occurred_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13);
