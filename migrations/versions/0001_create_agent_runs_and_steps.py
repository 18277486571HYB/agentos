"""创建 agent_runs 和 agent_steps 表

迁移编号: 0001
回滚说明: downgrade() 会删除两张表，数据不可恢复，生产环境回滚前须备份。
兼容性: 新表，无旧数据兼容问题。
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """创建 agent_runs 和 agent_steps 表。"""

    op.execute("""
        CREATE TABLE IF NOT EXISTS agent_runs (
            id          UUID         PRIMARY KEY,
            tenant_id   VARCHAR(128) NOT NULL,
            agent_id    VARCHAR(256) NOT NULL,
            status      VARCHAR(32)  NOT NULL DEFAULT 'pending',
            metadata    JSONB        NOT NULL DEFAULT '{}',
            created_at  TIMESTAMPTZ  NOT NULL,
            updated_at  TIMESTAMPTZ  NOT NULL,
            finished_at TIMESTAMPTZ  NULL
        )
    """)

    # 按租户查询运行列表的高频索引
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_agent_runs_tenant_status
            ON agent_runs (tenant_id, status)
    """)

    op.execute("""
        CREATE TABLE IF NOT EXISTS agent_steps (
            id            UUID         PRIMARY KEY,
            run_id        UUID         NOT NULL
                REFERENCES agent_runs (id) ON DELETE CASCADE,
            tenant_id     VARCHAR(128) NOT NULL,
            step_index    INTEGER      NOT NULL,
            status        VARCHAR(32)  NOT NULL DEFAULT 'pending',
            created_at    TIMESTAMPTZ  NOT NULL,
            finished_at   TIMESTAMPTZ  NULL,
            input_data    TEXT         NULL,
            output_data   TEXT         NULL,
            error_message TEXT         NULL,
            UNIQUE (run_id, step_index)
        )
    """)

    # 按租户和运行查步骤的高频索引
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_agent_steps_tenant_run
            ON agent_steps (tenant_id, run_id, step_index)
    """)


def downgrade() -> None:
    """删除 agent_steps 和 agent_runs 表（顺序须与外键方向相反）。"""
    op.execute("DROP TABLE IF EXISTS agent_steps")
    op.execute("DROP TABLE IF EXISTS agent_runs")
