-- 列出 Task 下的 Artifact
-- 参数：$1=task_id, $2=tenant_id
SELECT id, tenant_id, task_id, run_id, step_id, artifact_type,
       display_name, storage_uri, mime_type, size_bytes,
       status, metadata, created_at, updated_at
FROM artifacts
WHERE task_id = $1
  AND tenant_id = $2
ORDER BY created_at ASC;
