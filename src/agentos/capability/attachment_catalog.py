"""附件 Catalog：平台「能处理哪些附件类型」的代码内事实源。

规则：
- 只依赖 stdlib（``tomllib``）与领域类型；不得接入任何基础设施。
- Catalog 随代码发布、运行期不可修改，是附件能力的上界（upper bound）。
- 租户只能通过数据库 Settings 在 Catalog 之内收紧（取子集），无法扩大。
  「平台是否支持某类型」是写代码，不是改配置。
- 未知扩展名一律不在 Catalog 中；提交与解析都据此 fail closed。
"""

from __future__ import annotations

import tomllib
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

_CATALOG_PATH = Path(__file__).parent / "attachment_catalog.toml"


class AttachmentKind(StrEnum):
    """附件在 Agent 链路中的处理方式。"""

    DOCUMENT = "document"  # 不进入模型消息，须由模型调用 document.read_attachment 读取
    IMAGE = "image"  # 可作为原生图片随消息发送，模型可直接查看


@dataclass(frozen=True, slots=True)
class AttachmentType:
    """Catalog 中的一种附件类型：规范化扩展名、处理方式与 MIME。"""

    extension: str
    kind: AttachmentKind
    mime: str


@dataclass(frozen=True, slots=True)
class AttachmentCatalog:
    """不可变的附件类型目录，按扩展名索引。"""

    types: dict[str, AttachmentType]

    @classmethod
    def load(cls, path: Path = _CATALOG_PATH) -> AttachmentCatalog:
        """从 TOML 加载 Catalog；文件缺失或结构非法时抛出，避免带病启动。"""
        with path.open("rb") as handle:
            raw = tomllib.load(handle)
        types: dict[str, AttachmentType] = {}
        for kind in AttachmentKind:
            section = raw.get(kind.value, {})
            if not isinstance(section, dict):
                raise ValueError(f"Catalog 段 {kind.value!r} 必须是表格")
            for extension, entry in section.items():
                normalized = str(extension).lstrip(".").lower()
                mime = ""
                if isinstance(entry, dict):
                    mime = str(entry.get("mime", ""))
                if not normalized or not mime:
                    raise ValueError(f"Catalog 条目 {kind.value}.{extension} 缺少 mime")
                if normalized in types:
                    raise ValueError(f"Catalog 扩展名重复：{normalized}")
                types[normalized] = AttachmentType(extension=normalized, kind=kind, mime=mime)
        if not types:
            raise ValueError("Catalog 为空，至少需要一个附件类型")
        return cls(types=types)

    def resolve(self, extension: str) -> AttachmentType | None:
        """按扩展名解析类型；不在 Catalog 中时返回 None（调用方据此拒绝）。"""
        return self.types.get(extension.lstrip(".").lower())

    def extensions(self) -> frozenset[str]:
        """Catalog 支持的全部扩展名。"""
        return frozenset(self.types)

    def extensions_of_kind(self, kind: AttachmentKind) -> frozenset[str]:
        """某一处理方式下的全部扩展名。"""
        return frozenset(t.extension for t in self.types.values() if t.kind == kind)

    def mime_for(self, extension: str) -> str | None:
        """返回扩展名对应的 MIME；未知时返回 None。"""
        resolved = self.resolve(extension)
        return resolved.mime if resolved is not None else None

    def is_image(self, extension: str) -> bool:
        """该扩展名是否走原生图片通道。"""
        resolved = self.resolve(extension)
        return resolved is not None and resolved.kind == AttachmentKind.IMAGE

    def unknown_extensions(self, extensions: set[str]) -> list[str]:
        """返回不在 Catalog 中的扩展名（排序后），供配置校验提示。"""
        unknown = {e.lstrip(".").lower() for e in extensions} - set(self.types)
        return sorted(unknown)


# 进程级默认 Catalog：随代码发布，只读。
DEFAULT_CATALOG = AttachmentCatalog.load()
