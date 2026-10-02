-- 查询某次运行下的所有步骤，按 step_index 升序排列
-- 参数：$1=tenant_id, $2=run_id
SELECT id, run_id, tenant_id, step_index, status, created_at, finished_at,
       input_data, output_data, error_message
FROM agent_steps
WHERE tenant_id = $1
  AND run_id    = $2
ORDER BY step_index ASC;
