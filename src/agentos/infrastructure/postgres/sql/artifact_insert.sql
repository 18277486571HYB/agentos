-- 新增或更新 Artifact（幂等 upsert）
-- 参数：$1=id, $2=tenant_id, $3=task_id, $4=run_id, $5=step_id,
--       $6=artifact_type, $7=display_name, $8=storage_uri, $9=mime_type,
--       $10=size_bytes, $11=status, $12=metadata, $13=created_at, $14=updated_at
INSERT INTO artifacts (id, tenant_id, task_id, run_id, step_id,
                        artifact_type, display_name, storage_uri, mime_type,
                        size_bytes, status, metadata, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb, $13, $14)
ON CONFLICT (id) DO UPDATE
    SET size_bytes  = EXCLUDED.size_bytes,
        status      = EXCLUDED.status,
        metadata    = EXCLUDED.metadata,
        updated_at  = EXCLUDED.updated_at
RETURNING id, tenant_id, task_id, run_id, step_id, artifact_type,
          display_name, storage_uri, mime_type, size_bytes,
          status, metadata, created_at, updated_at;
