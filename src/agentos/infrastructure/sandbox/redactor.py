"""沙箱出口与标准输出脱敏器：精确擦除已知凭证并掩码常见 PII。"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from urllib.parse import quote, quote_plus


@dataclass(frozen=True, slots=True)
class RedactionResult:
    """脱敏后的文本及审计计数。"""

    text: str
    count: int
    categories: tuple[str, ...]


# 正则掩码规则：(分类标签, 正则, 替换占位符)
_PII_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    (
        "PRIVATE_KEY",
        re.compile(
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"
        ),
        "[已脱敏:PRIVATE_KEY]",
    ),
    (
        "API_TOKEN",
        re.compile(r"\b(?:sk-[A-Za-z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16})\b"),
        "[已脱敏:SECRET]",
    ),
    (
        "BEARER",
        re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._\-]{12,}\b"),
        "Bearer [已脱敏:SECRET]",
    ),
    (
        "ID_CARD",
        re.compile(
            r"(?<!\d)(?:[1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx])(?!\d)"
        ),
        "[已脱敏:ID_CARD]",
    ),
    (
        "BANK_CARD",
        re.compile(r"(?<!\d)(?:62\d{14,17}|4\d{15}|5[1-5]\d{14})(?!\d)"),
        "[已脱敏:BANK_CARD]",
    ),
    (
        "PHONE",
        re.compile(r"(?<!\d)(?:\+?86[- ]?)?(1[3-9]\d{9})(?!\d)"),
        "[已脱敏:PHONE]",
    ),
    (
        "EMAIL",
        re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        "[已脱敏:EMAIL]",
    ),
)


class OutputRedactor:
    """防止明文凭证回显和 PII 原始明文离开沙箱离开模型上下文。"""

    def __init__(self, *, known_secrets: Iterable[bytes | bytearray] = ()) -> None:
        candidates: list[str] = []
        for raw in known_secrets:
            if not raw:
                continue
            text = bytes(raw).decode("utf-8", errors="ignore")
            if len(text) < 4:
                continue
            candidates.append(text)
            for encoded in (quote(text, safe=""), quote_plus(text)):
                if encoded != text:
                    candidates.append(encoded)
        # 最长优先匹配，避免短子串截断长凭证
        self._literal_secrets: tuple[str, ...] = tuple(
            sorted(set(candidates), key=len, reverse=True)
        )

    def redact(self, text: str, *, include_pii: bool = True) -> RedactionResult:
        """擦除全部已知密钥字面量，并按需脱敏常见 PII。"""
        if not text:
            return RedactionResult(text="", count=0, categories=())

        result = text
        total_count = 0
        categories: list[str] = []

        for secret in self._literal_secrets:
            if secret in result:
                hits = result.count(secret)
                result = result.replace(secret, "[已脱敏:SECRET]")
                total_count += hits
                if "SECRET" not in categories:
                    categories.append("SECRET")

        if include_pii:
            for category, pattern, replacement in _PII_PATTERNS:
                result, subs = pattern.subn(replacement, result)
                if subs > 0:
                    total_count += subs
                    if category not in categories:
                        categories.append(category)

        return RedactionResult(text=result, count=total_count, categories=tuple(categories))
