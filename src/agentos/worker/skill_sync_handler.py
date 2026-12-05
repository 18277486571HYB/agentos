"""SkillSyncHandler：消费一条 Skill 同步消息，把平台 Skill 复制进目标租户库。

与 ``EventIndexHandler`` 同一模式：消息只带标识（租户 + Skill 键 + 操作），
处理时从控制库按 (name, version) 重读权威内容，再写入消息指定租户库。
单租户失败由消费者按消息头计数重试，耗尽进 DLQ——平台 Skill 更新后
某个租户库暂不可用不再意味着该租户长期拿旧版本。

单库模式直接 ACK 跳过：单库里控制库与租户库是同一个库，写操作本身
已经生效，同步消息没有目标。
"""

from __future__ import annotations

import logging

from agentos.application.ports.skill_sync_message import SkillSyncMessage
from agentos.bootstrap.platform_skill_sync import PlatformSkillSync

LOGGER = logging.getLogger(__name__)


class SkillSyncPermanentError(Exception):
    """消息不可重试（内容缺失、格式矛盾）；直接进 DLQ。"""


class SkillSyncHandler:
    """消费一条 SkillSyncMessage 并保证控制库 → 目标租户库的复制。"""

    def __init__(
        self,
        *,
        sync: PlatformSkillSync,
        multi_db_enabled: bool,
    ) -> None:
        self._sync = sync
        self._multi_db_enabled = multi_db_enabled

    async def handle(self, message: SkillSyncMessage) -> None:
        """处理消息；返回成功后消费者才允许 ACK。

        按 (name, version) 从控制库重读该 Skill 快照（含资源），写入消息
        指定的目标租户库。快照里没有该 Skill（被删除等）视为不可重试错误。
        """
        if not self._multi_db_enabled:
            LOGGER.debug("单库模式，跳过 Skill 同步消息：%s", message.skill_name)
            return
        snapshot = await self._sync.snapshot_for(name=message.skill_name, version=message.version)
        if snapshot is None or not snapshot.skills:
            raise SkillSyncPermanentError(
                f"控制库中不存在 Skill {message.skill_name!r} v{message.version}，"
                "无法同步（可能已被删除）"
            )
        await self._sync.apply_snapshot(snapshot, target_tenant_id=message.target_tenant_id)
        LOGGER.info(
            "Skill 同步完成",
            extra={
                "skill_name": message.skill_name,
                "version": message.version,
                "operation": message.operation,
                "target_tenant_id": message.target_tenant_id,
            },
        )
