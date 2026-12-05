-- 新增或更新资源文件（upsert）；UNIQUE(skill_id, path) 由迁移建立。
-- ON CONFLICT (id) 与 (skill_id, path) 二选一命中：平台传播按 id 对齐，
-- 同库重传按唯一键对齐。
-- 参数：$1=id, $2=skill_id, $3=tenant_id, $4=path, $5=content,
--        $6=content_hash, $7=created_at
INSERT INTO skill_resources (
    id, skill_id, tenant_id, path, content, content_hash, created_at
)
VALUES ($1, $2::uuid, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO UPDATE
    SET content      = EXCLUDED.content,
        content_hash = EXCLUDED.content_hash
WHERE skill_resources.tenant_id = EXCLUDED.tenant_id
RETURNING id;
