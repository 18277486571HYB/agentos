"""Skill 内容的读取抽象：Runtime 的 ``skills.load`` / ``skills.read_resource`` 经此访问。

为什么单独一层：第一版内容在数据库（skill_resources 表 + skills.instructions），
但正文与资源的获取路径不应散落在 Loop 里——后续引入对象存储或文件系统时，
换一个实现即可，Runtime 调度代码不动。

规则：
- 本适配器只做「按租户读」，不做授权判定；Session 范围与 ACTIVE 校验
  由 Loop 侧的 skill_search/skill_loader 负责（见 runtime/skill_loader.py）。
- 路径校验在这里复用治理规则，双端设卡。
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from agentos.application.skill_governance import validate_resource_path
from agentos.domain.errors import InvalidArgumentError, NotFoundError
from agentos.domain.skill import SkillResourceMeta

if TYPE_CHECKING:
    from agentos.domain.ports import UnitOfWork

UowFactory = Callable[[], "UnitOfWork"]

_VERSION_CACHE_MAX_ITEMS = 128


@dataclass(frozen=True, slots=True)
class LoadedSkill:
    """一次 Skill 正文加载的结果：内容 + 版本锚点。

    ``content_hash`` 与 ``version`` 会写入 TOOL_RESULT 事件的 payload：
    Task 恢复时据此识别「当时加载的是哪个版本」，已被持久化的加载
    结果不会被 Skill 更新覆盖。
    """

    name: str
    version: str
    display_name: str
    instructions: str
    content_hash: str


@dataclass(frozen=True, slots=True)
class ResourceListing:
    """一个 Skill 的资源清单（不含内容，供模型决定读哪个或先 grep 定位）。"""

    skill_name: str
    paths: tuple[str, ...]
    items: tuple[SkillResourceMeta, ...] = ()


@dataclass(frozen=True, slots=True)
class ResourceGrepMatch:
    """单条资源关键词命中：路径、1-based 行号与上下文片段。"""

    path: str
    line_no: int
    snippet: str


def _validate_path_prefix(prefix: str) -> str:
    """校验资源搜索路径前缀；禁止越级、绝对路径、反斜杠与控制字符。"""
    cleaned = prefix.strip()
    if not cleaned:
        return ""
    if "\\" in cleaned:
        raise InvalidArgumentError(f"path_prefix 含反斜杠 {prefix!r}，请使用 / 分隔")
    if cleaned.startswith("/"):
        raise InvalidArgumentError(f"path_prefix 不能为绝对路径 {prefix!r}")
    if any(seg == ".." for seg in cleaned.split("/")):
        raise InvalidArgumentError(f"path_prefix 含越级段 {prefix!r}")
    if any(ord(ch) < 0x20 for ch in cleaned):
        raise InvalidArgumentError(f"path_prefix 含控制字符 {prefix!r}")
    return cleaned


def _extract_grep_matches(
    *,
    path: str,
    content: str,
    needle_lower: str,
    context_lines: int,
    remaining_matches: int,
    remaining_chars: int,
) -> tuple[list[ResourceGrepMatch], int, bool]:
    """在单个资源文本中按行做字面量不区分大小写匹配，返回 (命中列表, 消耗字符数, 是否截断)。"""
    lines = content.splitlines()
    total = len(lines)
    matches: list[ResourceGrepMatch] = []
    used_chars = 0
    truncated = False
    for idx, line in enumerate(lines):
        if needle_lower not in line.lower():
            continue
        if len(matches) >= remaining_matches:
            truncated = True
            break
        start = max(0, idx - context_lines)
        end = min(total, idx + context_lines + 1)
        snippet_lines = [f"{ln + 1}: {lines[ln]}" for ln in range(start, end)]
        snippet = "\n".join(snippet_lines)
        if matches and used_chars + len(snippet) > remaining_chars:
            truncated = True
            break
        matches.append(ResourceGrepMatch(path=path, line_no=idx + 1, snippet=snippet))
        used_chars += len(snippet)
    return matches, used_chars, truncated


class DbSkillContentStore:
    """基于 UnitOfWork 的 Skill 内容读取实现（第一版唯一实现）。"""

    def __init__(self, uow_factory: UowFactory) -> None:
        self._uow_factory = uow_factory
        # 仅按不可变版本 (tenant_id, name, version) 做轻量 LRU 缓存，减少重复读库。
        self._version_cache: OrderedDict[tuple[str, str, str], LoadedSkill] = OrderedDict()

    def _cache_get(self, key: tuple[str, str, str]) -> LoadedSkill | None:
        cached = self._version_cache.get(key)
        if cached is not None:
            self._version_cache.move_to_end(key)
        return cached

    def _cache_put(self, key: tuple[str, str, str], value: LoadedSkill) -> None:
        self._version_cache[key] = value
        self._version_cache.move_to_end(key)
        while len(self._version_cache) > _VERSION_CACHE_MAX_ITEMS:
            self._version_cache.popitem(last=False)

    async def load_instructions_by_name(
        self,
        *,
        name: str,
        tenant_id: str,
        version: str | None = None,
    ) -> LoadedSkill | None:
        """读取 Skill 正文；平台 Skill 一并可读。

        ``version`` 为 None 时取同名最新创建的 ACTIVE 行（旧会话兼容路径）；
        指定版本时按 (name, version) 精确加载——Session 锚定路径，行存在
        即可读（后续被停用不影响已锚定会话，恢复与重放的确定性来源）。
        """
        if version is not None:
            cached = self._cache_get((tenant_id, name, version))
            if cached is not None:
                return cached
        async with self._uow_factory() as uow:
            if version is not None:
                skill = await uow.skills.get_by_name_version(name, version, tenant_id)
            else:
                skills = await uow.skills.list_by_tenant(tenant_id, names=[name])
                skill = next((s for s in skills if s.is_loadable), None)
        if skill is None:
            return None
        loaded = LoadedSkill(
            name=skill.name,
            version=skill.version,
            display_name=skill.display_name,
            instructions=skill.instructions,
            content_hash=skill.content_hash,
        )
        if version is not None:
            self._cache_put((tenant_id, name, version), loaded)
        return loaded

    async def list_resource_paths(
        self,
        *,
        name: str,
        tenant_id: str,
        version: str | None = None,
    ) -> ResourceListing:
        """列出某 Skill 的资源轻量元数据（不读取正文，避免触发 TOAST 传输）。"""
        async with self._uow_factory() as uow:
            if version is not None:
                skill = await uow.skills.get_by_name_version(name, version, tenant_id)
            else:
                skills = await uow.skills.list_by_tenant(tenant_id, names=[name])
                skill = next((s for s in skills if s.is_loadable), None)
            if skill is None:
                raise NotFoundError("Skill", name)
            metas = await uow.skills.list_resource_meta(skill_id=skill.id, tenant_id=tenant_id)
            return ResourceListing(
                skill_name=skill.name,
                paths=tuple(m.path for m in metas),
                items=tuple(metas),
            )

    async def grep_resources(
        self,
        *,
        name: str,
        query: str,
        tenant_id: str,
        version: str | None = None,
        path_prefix: str | None = None,
        context_lines: int = 2,
        max_matches: int = 25,
        max_chars: int = 12_000,
    ) -> tuple[LoadedSkill, list[ResourceGrepMatch], bool]:
        """在单个 Skill 的资源文件中按字面量关键词定位行号与上下文片段。"""
        needle = query.strip()
        if not needle:
            raise InvalidArgumentError("检索关键词 query 不能为空")
        safe_prefix = _validate_path_prefix(path_prefix or "") or None
        clamped_context = max(0, min(context_lines, 5))
        clamped_matches = max(1, min(max_matches, 50))
        async with self._uow_factory() as uow:
            if version is not None:
                skill = await uow.skills.get_by_name_version(name, version, tenant_id)
            else:
                skills = await uow.skills.list_by_tenant(tenant_id, names=[name])
                skill = next((s for s in skills if s.is_loadable), None)
            if skill is None:
                raise NotFoundError("Skill", name)
            candidates = await uow.skills.search_resources(
                skill_id=skill.id,
                tenant_id=tenant_id,
                keyword=needle,
                path_prefix=safe_prefix,
                limit=20,
            )
        loaded = LoadedSkill(
            name=skill.name,
            version=skill.version,
            display_name=skill.display_name,
            instructions=skill.instructions,
            content_hash=skill.content_hash,
        )
        needle_lower = needle.lower()
        all_matches: list[ResourceGrepMatch] = []
        used_chars = 0
        truncated = False
        for resource in candidates:
            remaining_matches = clamped_matches - len(all_matches)
            remaining_chars = max_chars - used_chars
            if remaining_matches <= 0 or remaining_chars <= 0:
                truncated = True
                break
            file_matches, file_chars, file_truncated = _extract_grep_matches(
                path=resource.path,
                content=resource.content,
                needle_lower=needle_lower,
                context_lines=clamped_context,
                remaining_matches=remaining_matches,
                remaining_chars=remaining_chars,
            )
            all_matches.extend(file_matches)
            used_chars += file_chars
            if file_truncated:
                truncated = True
                break
        return loaded, all_matches, truncated

    async def read_resource(
        self,
        *,
        name: str,
        path: str,
        tenant_id: str,
        version: str | None = None,
    ) -> tuple[LoadedSkill, str]:
        """读取 Skill 的资源内容；返回（Skill 锚点, 资源文本）。

        路径校验在治理层完成，穿越/绝对路径在这里就拒绝；
        ``version`` 语义与 ``load_instructions_by_name`` 相同；
        找不到 Skill 或资源时抛 NotFoundError。
        """
        validate_resource_path(path)
        async with self._uow_factory() as uow:
            if version is not None:
                skill = await uow.skills.get_by_name_version(name, version, tenant_id)
            else:
                skills = await uow.skills.list_by_tenant(tenant_id, names=[name])
                skill = next((s for s in skills if s.is_loadable), None)
            if skill is None:
                raise NotFoundError("Skill", name)
            resource = await uow.skills.get_resource(
                skill_id=skill.id, path=path, tenant_id=tenant_id
            )
            if resource is None:
                raise NotFoundError("SkillResource", path)
            return (
                LoadedSkill(
                    name=skill.name,
                    version=skill.version,
                    display_name=skill.display_name,
                    instructions=skill.instructions,
                    content_hash=skill.content_hash,
                ),
                resource.content,
            )
