-- 按租户和 ID 查询 Artifact
-- 参数：$1=artifact_id, $2=tenant_id
SELECT id, tenant_id, task_id, run_id, step_id, artifact_type,
       display_name, storage_uri, mime_type, size_bytes,
       status, metadata, created_at, updated_at
FROM artifacts
WHERE id = $1
  AND tenant_id = $2;
