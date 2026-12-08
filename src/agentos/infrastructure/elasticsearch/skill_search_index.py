"""Skill 搜索的 ES 索引与检索（BM25，复用事件索引的分析器策略）。

为什么单独一个索引：Skill 是低频写、全局读的管理数据，与高频追加的
会话事件生命周期完全不同——独立索引独立 mapping，重建与调优互不影响。
第一版只做 BM25（``ik_max_word`` 建索引 / ``ik_smart`` 查询，与事件
索引同一组合）；Embedding 向量字段留待 Skill 库规模上来后加字段。

写侧（低频管理操作直写，不进 Outbox）：
- 上传/审批/启停后 ``index_skill`` 直写，失败记日志不阻断管理操作
  （ES 是检索加速层不是事实源，事实源在 PostgreSQL）；
- 停用后 ``delete_skill`` 移除文档，保证停用即刻不可检索；
- Worker 启动时 ``reindex_all`` 全量重建（幂等 doc_id），兜住 ES 停机
  期间丢失的更新。

读侧（``ElasticsearchSkillSearcher``）：
- ES 只负责排序：BM25 ``multi_match`` 命中后按 name 回 PostgreSQL 取
  完整 Skill 对象（版本锚定与展示字段以 DB 为准，ES 文档可能滞后）；
- Session 范围与租户边界用 term/terms filter 收紧，ES 查询失败或未
  装配时调用方回落内存关键词匹配（``runtime/skill_search.py``）。
"""

from __future__ import annotations

import logging
import uuid
from collections.abc import Sequence
from typing import Any

from agentos.domain.skill import Skill

LOGGER = logging.getLogger(__name__)

_INDEX_NAME = "agentos_skills"
_WRITE_INDEX_NAME = "agentos_skills_v1"

_SEARCH_ANALYZER_BY_INDEX_ANALYZER = {"ik_max_word": "ik_smart"}

_DOC_ID_FORMAT = "{tenant_id}:{name}:{version}"


def _skill_doc_id(skill: Skill) -> str:
    """文档 ID：租户 + 名称 + 版本，天然幂等（同键重复写入即覆盖）。"""
    return _DOC_ID_FORMAT.format(tenant_id=skill.tenant_id, name=skill.name, version=skill.version)


class SkillSearchIndexer:
    """把 Skill 声明写入 ES 检索索引；es_client 由装配层注入并管理生命周期。"""

    def __init__(
        self,
        es_client: Any,
        index_name: str = _WRITE_INDEX_NAME,
        content_analyzer: str | None = None,
    ) -> None:
        self._es = es_client
        self._index = index_name
        self._content_analyzer = content_analyzer

    def _text_mapping(self) -> dict[str, Any]:
        mapping: dict[str, Any] = {"type": "text"}
        if not self._content_analyzer:
            return mapping
        mapping["analyzer"] = self._content_analyzer
        search_analyzer = _SEARCH_ANALYZER_BY_INDEX_ANALYZER.get(self._content_analyzer)
        if search_analyzer is not None:
            mapping["search_analyzer"] = search_analyzer
        return mapping

    async def ensure_index(self, *, read_alias: str, write_index: str) -> None:
        """创建或校验 Skill 检索索引，并把读别名指向写索引。"""
        if not write_index.strip() or not read_alias.strip():
            raise ValueError("Skill 检索索引名和别名不能为空")
        mappings = {
            "properties": {
                "tenant_id": {"type": "keyword"},
                "name": {"type": "keyword"},
                "version": {"type": "keyword"},
                "status": {"type": "keyword"},
                "display_name": self._text_mapping(),
                "description": self._text_mapping(),
                "resource_outline": self._text_mapping(),
                "instructions": self._text_mapping(),
                "tool_names": {"type": "keyword"},
                "updated_at": {"type": "date"},
            }
        }
        try:
            exists = await self._es.indices.exists(index=write_index)
            if not exists:
                await self._es.indices.create(index=write_index, mappings=mappings)
            aliases: dict[str, Any] = {}
            try:
                aliases = await self._es.indices.get_alias(name=read_alias)
            except Exception:
                aliases = {}
            actions: list[dict[str, Any]] = [
                {"remove": {"index": index_name, "alias": read_alias}} for index_name in aliases
            ]
            actions.append(
                {
                    "add": {
                        "index": write_index,
                        "alias": read_alias,
                        "is_write_index": True,
                    }
                }
            )
            if actions:
                await self._es.indices.update_aliases(actions=actions)
        except ValueError:
            raise
        except Exception as exc:
            raise RuntimeError(f"Skill 检索索引初始化失败：{exc}") from exc

    async def index_skill(
        self,
        skill: Skill,
        *,
        resource_paths: Sequence[str] | None = None,
    ) -> None:
        """写入或更新一个 Skill 的检索文档（幂等 doc_id；整 Skill 单文档不切 Chunk）。"""
        document: dict[str, Any] = {
            "tenant_id": skill.tenant_id,
            "name": skill.name,
            "version": skill.version,
            "status": skill.status.value,
            "display_name": skill.display_name,
            "description": skill.description,
            "resource_outline": "\n".join(resource_paths or ()),
            "instructions": skill.instructions,
            "tool_names": list(skill.tool_names),
            "updated_at": skill.updated_at.isoformat(),
        }
        try:
            await self._es.index(index=self._index, id=_skill_doc_id(skill), document=document)
        except Exception as exc:
            raise RuntimeError(f"Skill 检索文档写入失败：{exc}") from exc

    async def delete_skill(self, *, tenant_id: str, name: str, version: str) -> None:
        """移除一个 Skill 的检索文档（停用/下线后不可再被检索命中）。"""
        try:
            await self._es.delete(
                index=self._index,
                id=_DOC_ID_FORMAT.format(tenant_id=tenant_id, name=name, version=version),
                ignore=[404],
            )
        except Exception as exc:
            raise RuntimeError(f"Skill 检索文档删除失败：{exc}") from exc

    async def reindex_all(
        self,
        skills: list[Skill],
        *,
        resource_paths_by_skill: dict[uuid.UUID, list[str]] | None = None,
    ) -> int:
        """全量重建：清空写索引后批量写入（Worker 启动兜底）。"""
        try:
            await self._es.delete_by_query(
                index=self._index,
                body={"query": {"match_all": {}}},
                conflicts="proceed",
                refresh=True,
            )
            paths_map = resource_paths_by_skill or {}
            for skill in skills:
                await self.index_skill(skill, resource_paths=paths_map.get(skill.id))
        except Exception as exc:
            raise RuntimeError(f"Skill 检索索引全量重建失败：{exc}") from exc
        return len(skills)


class ElasticsearchSkillSearcher:
    """用 ES BM25 给 skills.search 排序；命中后回 PostgreSQL 取完整 Skill。

    租户边界与 Session 范围在查询里用 filter 收紧：只召回
    ``tenant_id IN (租户, __platform__)``、``name ∈ Session 范围``、
    ``status = active`` 的文档。ES 故障由调用方回落内存匹配。
    """

    def __init__(
        self,
        es_client: Any,
        indexer: SkillSearchIndexer,
        index_name: str = _INDEX_NAME,
        recall_size: int = 50,
    ) -> None:
        self._es = es_client
        self._indexer = indexer
        self._index = index_name
        self._recall_size = recall_size

    async def ranked_names(
        self,
        *,
        query: str,
        tenant_id: str,
        allowed_names: list[str],
        limit: int,
    ) -> list[str] | None:
        """返回按相关性排序的 Skill name 列表；ES 不可用返回 None（调用方回落）。

        名称白名单恒以调用方传入为准：ES 文档滞后不会扩大召回范围。
        """
        body = {
            "query": {
                "bool": {
                    "must": {
                        "multi_match": {
                            "query": query,
                            "fields": [
                                "display_name^3",
                                "description^2",
                                "resource_outline",
                                "instructions^0.5",
                            ],
                        }
                    },
                    "filter": [
                        {"terms": {"tenant_id": [tenant_id, "__platform__"]}},
                        {"terms": {"name": allowed_names}},
                        {"term": {"status": "active"}},
                    ],
                }
            },
            "size": min(limit, self._recall_size),
            "_source": ["name"],
        }
        try:
            resp = await self._es.search(index=self._index, body=body)
        except Exception as exc:
            LOGGER.warning("Skill 检索 ES 查询失败，回落内存匹配：%s", exc)
            return None
        hits = resp.get("hits", {}).get("hits", [])
        names: list[str] = []
        seen: set[str] = set()
        for hit in hits:
            name = hit.get("_source", {}).get("name")
            if isinstance(name, str) and name not in seen:
                names.append(name)
                seen.add(name)
        return names
