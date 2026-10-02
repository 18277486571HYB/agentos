"""创建 task_leases 表

迁移编号: 0003
依赖: 0002（tasks 表已存在）
回滚说明: downgrade() 删除 task_leases 表，数据不可恢复，回滚前须确保所有 Worker 已停止。
兼容性: 新表，不影响现有 0001/0002 表结构和 API 行为。
"""

from __future__ import annotations

from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """创建 task_leases 表，用于 Worker 排他性执行和 Fencing 保护。"""

    op.execute("""
        CREATE TABLE IF NOT EXISTS task_leases (
            task_id        TEXT         PRIMARY KEY,
            worker_id      TEXT         NOT NULL,
            fencing_token  BIGINT       NOT NULL DEFAULT 1,
            acquired_at    TIMESTAMPTZ  NOT NULL,
            expires_at     TIMESTAMPTZ  NOT NULL
        )
    """)

    # 按超时时间扫描过期租约（RecoveryScanner 使用）
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_task_leases_expires_at
            ON task_leases (expires_at)
    """)


def downgrade() -> None:
    """删除 task_leases 表。"""
    op.execute("DROP TABLE IF EXISTS task_leases")
