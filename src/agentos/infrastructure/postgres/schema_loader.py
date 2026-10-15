"""Schema SQL 加载与拆分(迁移工具与租户供给共用的单一实现)。

背景:迁移文件与 scripts/schema.sql 都可能包含 psql 元命令 \\i(引用
sql/ 目录的共享 SQL)与 DO $$ ... $$ 块。asyncpg 逐句执行需要
- 展开 \\i 引用(相对仓库根,仅允许 sql/ 目录内),
- 按分号拆分且跳过 dollar-quote 内部与注释行。

这两件事此前内联在 scripts/migrate.py;供给新租户库同样需要,故提取为
可导入模块,保持单一实现。
"""

from __future__ import annotations

import re
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[4]
_SQL_DIR = _REPO_ROOT / "src" / "agentos" / "infrastructure" / "postgres" / "sql"
_SCHEMA_SQL_PATH = _REPO_ROOT / "scripts" / "schema.sql"


class SchemaLoadError(RuntimeError):
    """SQL 文件缺失或引用越权。"""


def repo_root() -> Path:
    return _REPO_ROOT


def schema_sql_path() -> Path:
    return _SCHEMA_SQL_PATH


def expand_includes(sql_text: str, origin: Path) -> str:
    """展开 psql 风格的 \\i 引用(相对仓库根),不依赖 psql 安装。

    只允许引用 sql/ 目录下的文件,防止迁移文件越权读取任意路径。
    """
    lines: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("\\i "):
            rel = stripped[len("\\i ") :].strip()
            target = (_REPO_ROOT / rel).resolve()
            if _SQL_DIR.resolve() not in target.parents:
                raise SchemaLoadError(f"引用了 SQL 目录之外的文件:{rel}")
            if not target.exists():
                raise SchemaLoadError(f"引用的文件不存在:{rel}")
            lines.append(target.read_text(encoding="utf-8"))
        else:
            lines.append(line)
    return "\n".join(lines)


_DOLLAR_TAG_RE = re.compile(r"\$[A-Za-z_]*\$")
_COMMENT_LINE_RE = re.compile(r"^\s*--")


def _is_effective_statement(stmt: str) -> bool:
    """剔除纯注释/空白「语句」:asyncpg 对无 SQL 的文本 execute 会因
    服务端返回 NULL 命令标签而抛 AttributeError。"""
    return any(not _COMMENT_LINE_RE.match(line) and line.strip() for line in stmt.splitlines())


def split_statements(sql_text: str) -> list[str]:
    """按分号拆分 SQL 文本;正确跳过 $tag$ ... $tag$(DO 块/函数体)内部。

    扫描逻辑:在 dollar-quote 外遇到「;」即切分;进入 $...$ 后,
    只有出现完全相同的闭合标签才恢复切分(嵌套同标签在 PG 中非法,可不虑)。
    注释行(-- 开头)中的分号不切分。
    """
    statements: list[str] = []
    buffer_start = 0
    pos = 0
    n = len(sql_text)
    open_tag: str | None = None
    while pos < n:
        ch = sql_text[pos]
        if open_tag is None:
            if ch == "-" and sql_text.startswith("--", pos):
                newline = sql_text.find("\n", pos)
                pos = n if newline == -1 else newline + 1
                continue
            match = _DOLLAR_TAG_RE.match(sql_text, pos)
            if match:
                open_tag = match.group(0)
                pos = match.end()
                continue
            if ch == ";":
                stmt = sql_text[buffer_start : pos + 1].strip()
                if stmt and stmt != ";" and _is_effective_statement(stmt):
                    statements.append(stmt)
                buffer_start = pos + 1
        else:
            close_at = sql_text.find(open_tag, pos)
            if close_at == -1:
                break  # 未闭合:剩余文本全部属于该块
            pos = close_at + len(open_tag)
            open_tag = None
            continue
        pos += 1
    tail = sql_text[buffer_start:].strip()
    if tail and _is_effective_statement(tail):
        statements.append(tail)
    return statements


def load_schema_statements() -> list[str]:
    """读取 scripts/schema.sql 并经 \\i 展开、分号拆分后的语句列表。"""
    if not _SCHEMA_SQL_PATH.exists():
        raise SchemaLoadError(f"schema.sql 不存在:{_SCHEMA_SQL_PATH}")
    text = expand_includes(_SCHEMA_SQL_PATH.read_text(encoding="utf-8"), _SCHEMA_SQL_PATH)
    return split_statements(text)
