"""企业级加密沙箱内置工具：支持凭证代理调用与敏感附件「可用不可见」脱敏分析。"""

from __future__ import annotations

import json
import uuid
from typing import Any

from agentos.application.sandbox_service import SandboxService
from agentos.domain.errors import AgentOSError
from agentos.domain.inline_attachment import InlineAttachment
from agentos.domain.sandbox import SandboxExecRequest, SandboxResourceLimits
from agentos.infrastructure.postgres.tenant_context import tenant_scope
from agentos.infrastructure.tools.inprocess_executor import register_tool
from agentos.infrastructure.tools.tool_context import ToolInvocationContext

_sandbox_service: SandboxService | None = None


def set_sandbox_service(service: SandboxService | None) -> None:
    """由组装层（Worker / API 启动根）注入 SandboxService 实例。"""
    global _sandbox_service
    _sandbox_service = service


def _require_service() -> SandboxService:
    if _sandbox_service is None:
        raise RuntimeError("加密沙箱服务尚未初始化")
    return _sandbox_service


def _parse_optional_uuid(raw: str | None) -> uuid.UUID | None:
    if not raw or not str(raw).strip():
        return None
    try:
        return uuid.UUID(str(raw).strip())
    except ValueError:
        return None


SANDBOX_TOOLS: list[dict[str, Any]] = [
    {
        "name": "sandbox.run_python",
        "description": (
            "在隔离加密沙箱中安全运行 Python 代码，支持读取授权附件及通过 Egress Proxy "
            "代理访问受白名单约束的外部 API（凭证绝不暴露给沙箱和模型）。"
            "工作区内置 `agentos_sandbox_helper` 模块（提供 `list_attachments()`、"
            "`attachment_path(name)`、`proxy_request(credential_name, method, url, ...)`）。"
            "任务完成后工作区自动 Crypto-Shredding 加密擦除，标准输出默认自动脱敏 PII 与密钥。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "code": {
                    "type": "string",
                    "description": "要在隔离加密沙箱中执行的 Python 3 脚本代码",
                },
                "credential_names": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": (
                        "可选：本次执行允许经 Egress Proxy 代理注密使用的托管凭证名称列表"
                    ),
                },
                "attachment_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "可选：挂载进沙箱只读附件目录处理的附件 attachment_id 列表",
                },
                "redact_output": {
                    "type": "boolean",
                    "default": True,
                    "description": (
                        "是否对标准输出中的手机号/身份证号/银行卡号/邮箱做自动 PII 脱敏"
                        "（默认 true）"
                    ),
                },
                "timeout_seconds": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 300,
                    "default": 30,
                    "description": "单次沙箱执行超时秒数（1..300，默认 30）",
                },
            },
            "required": ["code"],
        },
    },
    {
        "name": "sandbox.analyze_attachment",
        "description": (
            "在加密沙箱内对包含敏感信息（身份证/手机号/银行卡/邮箱/薪资等）的附件执行「可用不可见」"
            "离线分析，自动完成解析、聚合统计或脱敏预览，只把脱敏安全结果返回给大模型，原始明文不出沙箱。"
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "attachment_id": {
                    "type": "string",
                    "description": "待分析附件的 attachment_id",
                },
                "operation": {
                    "type": "string",
                    "enum": ["summary", "redacted_preview", "column_stats"],
                    "default": "summary",
                    "description": (
                        "summary=总行数/字段与安全概要；redacted_preview=脱敏后前 N 行预览；"
                        "column_stats=CSV/JSON 数值列统计（均值/最小/最大/非空计数）"
                    ),
                },
                "max_rows": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 100,
                    "default": 20,
                    "description": "preview 模式返回的最大脱敏样本行数",
                },
            },
            "required": ["attachment_id"],
        },
    },
]


async def _resolve_attachments(
    ctx: ToolInvocationContext, attachment_ids: list[str]
) -> tuple[InlineAttachment, ...]:
    if not attachment_ids:
        return ()
    if ctx.attachment_resolver is None:
        raise RuntimeError("当前调用上下文未配备附件解析器，无法挂载附件进沙箱")
    resolved_list: list[InlineAttachment] = []
    for raw_id in dict.fromkeys(str(i).strip() for i in attachment_ids if str(i).strip()):
        loaded = await ctx.attachment_resolver.read_attachment(
            tenant_id=ctx.tenant_id,
            session_id=ctx.session_id,
            task_id=ctx.task_id,
            attachment_id=raw_id,
        )
        resolved_list.append(
            InlineAttachment(
                attachment_id=raw_id,
                display_name=loaded.display_name,
                extension=loaded.extension,
                content=loaded.content,
            )
        )
    return tuple(resolved_list)


@register_tool("sandbox.run_python")
async def sandbox_run_python(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """在加密沙箱内运行 Python 脚本，受控挂载附件并经 Egress Proxy 访问外部 API。"""
    try:
        svc = _require_service()
        code = str(args.get("code") or "")
        raw_creds = args.get("credential_names") or []
        cred_names = tuple(
            str(item).strip()
            for item in (raw_creds if isinstance(raw_creds, list) else [])
            if str(item).strip()
        )
        raw_att_ids = args.get("attachment_ids") or []
        att_ids = [
            str(item).strip()
            for item in (raw_att_ids if isinstance(raw_att_ids, list) else [])
            if str(item).strip()
        ]
        attachments = await _resolve_attachments(ctx, att_ids)
        redact_output = bool(args.get("redact_output", True))
        raw_timeout = args.get("timeout_seconds", 30)
        timeout = (
            max(1, min(int(raw_timeout), 300))
            if isinstance(raw_timeout, int) and not isinstance(raw_timeout, bool)
            else 30
        )

        req = SandboxExecRequest(
            tenant_id=ctx.tenant_id,
            execution_id=uuid.uuid4(),
            code=code,
            user_id=ctx.user_id,
            session_id=_parse_optional_uuid(ctx.session_id),
            task_id=_parse_optional_uuid(ctx.task_id),
            attachments=attachments,
            credential_names=cred_names,
            redact_output=redact_output,
            limits=SandboxResourceLimits(timeout_seconds=timeout),
        )
        with tenant_scope(ctx.tenant_id):
            res = await svc.execute(req)
        return json.dumps(
            {
                "exit_code": res.exit_code,
                "timed_out": res.timed_out,
                "stdout": res.stdout,
                "stderr": res.stderr,
                "redacted_count": res.redacted_count,
                "redacted_categories": list(res.redacted_categories),
                "egress_hosts": list(res.egress_hosts),
                "shredded": res.shredded,
                "runtime": res.runtime_kind.value,
                "duration_ms": res.duration_ms,
            },
            ensure_ascii=False,
        )
    except (AgentOSError, ValueError, RuntimeError) as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)


def _build_analyze_script(*, operation: str, max_rows: int) -> str:
    """构造在沙箱内部运行的通用附件统计与安全预览脚本（原始明文在输出端统一脱敏）。"""
    return f"""
import csv
import io
import json
from statistics import mean
import agentos_sandbox_helper as helper

names = helper.list_attachments()
if not names:
    print(json.dumps({{"error": "沙箱工作区中未找到任何已挂载附件"}}, ensure_ascii=False))
    raise SystemExit(1)

path = helper.attachment_path(names[0])
raw_bytes = path.read_bytes()
text = raw_bytes.decode("utf-8", errors="replace")
ext = path.suffix.lower()
op = {operation!r}
max_rows = {max_rows}

result = {{
    "file": path.name,
    "size_bytes": len(raw_bytes),
    "operation": op,
}}

if ext == ".csv":
    reader = csv.DictReader(io.StringIO(text))
    rows = list(reader)
    result["format"] = "csv"
    result["columns"] = list(reader.fieldnames or [])
    result["row_count"] = len(rows)
    if op == "redacted_preview":
        result["preview_rows"] = rows[:max_rows]
    elif op == "column_stats":
        stats = {{}}
        for col in (reader.fieldnames or []):
            nums = []
            non_empty = 0
            for row in rows:
                val = (row.get(col) or "").strip()
                if val:
                    non_empty += 1
                    try:
                        nums.append(float(val))
                    except ValueError:
                        pass
            col_stat = {{"non_empty": non_empty}}
            if nums:
                col_stat.update(
                    {{
                        "numeric_count": len(nums),
                        "min": min(nums),
                        "max": max(nums),
                        "avg": round(mean(nums), 4),
                    }}
                )
            stats[col] = col_stat
        result["column_stats"] = stats
elif ext == ".json":
    data = json.loads(text)
    result["format"] = "json"
    if isinstance(data, list):
        result["row_count"] = len(data)
        if op == "redacted_preview":
            result["preview_rows"] = data[:max_rows]
        elif op == "column_stats" and data and isinstance(data[0], dict):
            keys = list(data[0].keys())
            result["columns"] = keys
            stats = {{}}
            for k in keys:
                nums = [
                    float(item[k])
                    for item in data
                    if isinstance(item, dict)
                    and isinstance(item.get(k), (int, float))
                    and not isinstance(item.get(k), bool)
                ]
                col_info = {{"numeric_count": len(nums)}}
                if nums:
                    col_info.update(
                        {{"min": min(nums), "max": max(nums), "avg": round(mean(nums), 4)}}
                    )
                stats[k] = col_info
            result["column_stats"] = stats
    elif isinstance(data, dict):
        result["keys"] = list(data.keys())
        if op == "redacted_preview":
            result["preview"] = data
else:
    lines = text.splitlines()
    result["format"] = ext.lstrip(".") or "text"
    result["line_count"] = len(lines)
    if op == "redacted_preview":
        result["preview_lines"] = lines[:max_rows]

print(json.dumps(result, ensure_ascii=False))
"""


@register_tool("sandbox.analyze_attachment")
async def sandbox_analyze_attachment(args: dict[str, Any], ctx: ToolInvocationContext) -> str:
    """在加密沙箱中执行「可用不可见」敏感附件分析并返回 PII 脱敏后的结果。"""
    try:
        svc = _require_service()
        att_id = str(args.get("attachment_id") or "").strip()
        if not att_id:
            return json.dumps({"error": "attachment_id 不能为空"}, ensure_ascii=False)
        operation = str(args.get("operation") or "summary").strip()
        if operation not in {"summary", "redacted_preview", "column_stats"}:
            return json.dumps({"error": f"不支持的 operation：{operation}"}, ensure_ascii=False)
        raw_max_rows = args.get("max_rows", 20)
        max_rows = (
            max(1, min(int(raw_max_rows), 100))
            if isinstance(raw_max_rows, int) and not isinstance(raw_max_rows, bool)
            else 20
        )
        attachments = await _resolve_attachments(ctx, [att_id])
        script = _build_analyze_script(operation=operation, max_rows=max_rows)
        req = SandboxExecRequest(
            tenant_id=ctx.tenant_id,
            execution_id=uuid.uuid4(),
            code=script,
            user_id=ctx.user_id,
            session_id=_parse_optional_uuid(ctx.session_id),
            task_id=_parse_optional_uuid(ctx.task_id),
            attachments=attachments,
            credential_names=(),
            redact_output=True,
        )
        with tenant_scope(ctx.tenant_id):
            res = await svc.execute(req)
        return json.dumps(
            {
                "exit_code": res.exit_code,
                "stdout": res.stdout,
                "stderr": res.stderr,
                "redacted_count": res.redacted_count,
                "redacted_categories": list(res.redacted_categories),
                "shredded": res.shredded,
                "runtime": res.runtime_kind.value,
            },
            ensure_ascii=False,
        )
    except (AgentOSError, ValueError, RuntimeError) as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)
