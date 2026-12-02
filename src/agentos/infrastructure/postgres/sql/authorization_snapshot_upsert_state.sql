-- 记录本地快照版本（替换快照的第三步，与授权行同事务）
-- 参数：$1=tenant_id, $2=system_code, $3=version
INSERT INTO authorization_snapshot_state (tenant_id, system_code, version, synced_at, status)
VALUES ($1, $2, $3, CURRENT_TIMESTAMP, 'READY')
ON CONFLICT (tenant_id, system_code) DO UPDATE SET
    version = EXCLUDED.version,
    synced_at = EXCLUDED.synced_at,
    status = EXCLUDED.status;
