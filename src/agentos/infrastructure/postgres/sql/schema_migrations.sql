-- schema_migrations 版本表与 RLS 策略（供 0007 迁移与 schema.sql 复用）。

CREATE TABLE IF NOT EXISTS schema_migrations (
    version     TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
