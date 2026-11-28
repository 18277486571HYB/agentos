-- 返回上下文事件投影当前最大的 sequence。
-- 仅统计会参与模型上下文重建的事件；任务/运行生命周期事件不进入该读模型。
-- 参数：$1=session_id，$2=tenant_id
SELECT MAX(sequence) AS max_sequence
FROM agent_events
WHERE session_id = $1
  AND tenant_id = $2
  AND event_type IN ('user_message', 'model_response', 'tool_result', 'tool_error', 'context_compacted');
