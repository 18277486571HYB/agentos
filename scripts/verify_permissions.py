"""权限核验脚本（子步骤 2.7）：启动阶段只读核验 AgentOS 权限是否已在 chat-auth 中注册。

规则：
- 本脚本只执行只读查询，绝不自动 upsert 或重新激活已撤销的权限。
- 核验失败时以非零退出码退出，阻断 CI / 容器启动流程。
- 不在日志中记录 Token、Secret 或 chat-auth 返回的敏感内容。
- 权限清单来源：config/permissions_manifest.yaml

用法：
    python scripts/verify_permissions.py \
        --chat-auth-url http://localhost:8080 \
        --token <machine_token> \
        [--manifest config/permissions_manifest.yaml] \
        [--app-id agentos]

退出码：
    0  所有声明权限均已注册且有效
    1  有未注册或已撤销的权限（打印缺口清单）
    2  配置错误或 chat-auth 不可达
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

import httpx
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
)
LOGGER = logging.getLogger("verify_permissions")

# chat-auth 查询路径（与 chat_auth.py 中的约定一致）
_PATH_LIST_PERMISSIONS = "/api/v1/permissions"


def _load_manifest(manifest_path: Path) -> list[dict[str, str]]:
    """从 YAML 清单加载声明的权限列表。"""
    try:
        raw = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        LOGGER.error("权限清单文件不存在：%s", manifest_path)
        sys.exit(2)
    except yaml.YAMLError as exc:
        LOGGER.error("权限清单解析失败：%s", exc)
        sys.exit(2)

    permissions = raw.get("permissions", [])
    if not isinstance(permissions, list):
        LOGGER.error("权限清单格式错误：permissions 字段应为列表")
        sys.exit(2)
    return permissions  # type: ignore[return-value]


def _fetch_registered_permissions(
    chat_auth_url: str,
    token: str,
    app_id: str,
    timeout: float = 5.0,
) -> set[str]:
    """查询 chat-auth 中已注册的权限码集合。

    失败时返回空集合以触发核验失败，而不是静默通过。
    """
    url = f"{chat_auth_url.rstrip('/')}{_PATH_LIST_PERMISSIONS}"
    headers = {"Authorization": f"Bearer {token}"}
    params = {"app_id": app_id}

    try:
        with httpx.Client(timeout=timeout) as client:
            response = client.get(url, headers=headers, params=params)
            response.raise_for_status()
            data = response.json()
    except httpx.HTTPStatusError as exc:
        LOGGER.error(
            "chat-auth 返回错误状态码 %d，权限核验中止",
            exc.response.status_code,
        )
        sys.exit(2)
    except httpx.RequestError as exc:
        LOGGER.error("无法连接 chat-auth（%s）：%s", chat_auth_url, type(exc).__name__)
        sys.exit(2)
    except (json.JSONDecodeError, KeyError) as exc:
        LOGGER.error("chat-auth 响应解析失败：%s", exc)
        sys.exit(2)

    items = data.get("items", []) if isinstance(data, dict) else []
    return {
        item["code"]
        for item in items
        if isinstance(item, dict) and item.get("code") and item.get("effect") == "allow"
    }


def _verify(
    manifest_permissions: list[dict[str, str]],
    registered_codes: set[str],
) -> list[str]:
    """对比清单与已注册权限，返回未注册或已撤销的权限码列表。"""
    missing: list[str] = []
    for perm in manifest_permissions:
        code = perm.get("code", "")
        if not code:
            continue
        if perm.get("effect", "allow") != "allow":
            # deny 类权限无需在 chat-auth 注册
            continue
        if code not in registered_codes:
            missing.append(code)
    return missing


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="只读核验 AgentOS 权限是否已在 chat-auth 中注册"
    )
    parser.add_argument("--chat-auth-url", required=True, help="chat-auth 服务根 URL")
    parser.add_argument("--token", required=True, help="机器 Token（不打印到日志）")
    parser.add_argument(
        "--manifest",
        default="config/permissions_manifest.yaml",
        help="权限清单路径（默认：config/permissions_manifest.yaml）",
    )
    parser.add_argument("--app-id", default="agentos", help="AgentOS 的 app_id")
    parser.add_argument(
        "--timeout",
        type=float,
        default=5.0,
        help="HTTP 请求超时秒数（默认：5.0）",
    )
    args = parser.parse_args(argv)

    manifest_path = Path(args.manifest)
    LOGGER.info("加载权限清单：%s", manifest_path.resolve())
    manifest_permissions = _load_manifest(manifest_path)
    declared_count = sum(
        1 for p in manifest_permissions if p.get("effect", "allow") == "allow"
    )
    LOGGER.info("清单中声明了 %d 个 allow 权限", declared_count)

    LOGGER.info("查询 chat-auth 已注册权限（app_id=%s）", args.app_id)
    registered_codes = _fetch_registered_permissions(
        chat_auth_url=args.chat_auth_url,
        token=args.token,
        app_id=args.app_id,
        timeout=args.timeout,
    )
    LOGGER.info("chat-auth 返回 %d 个已注册权限", len(registered_codes))

    missing = _verify(manifest_permissions, registered_codes)

    if missing:
        LOGGER.error(
            "权限核验失败：以下 %d 个权限未在 chat-auth 中注册或已被撤销：",
            len(missing),
        )
        for code in missing:
            LOGGER.error("  缺少：%s", code)
        LOGGER.error(
            "请联系平台管理员在 chat-auth 中注册上述权限后再启动服务。"
            "禁止通过脚本自动 upsert 权限——所有权限变更须经人工审批。"
        )
        sys.exit(1)

    LOGGER.info("✓ 所有 %d 个权限均已在 chat-auth 中注册，核验通过。", declared_count)


if __name__ == "__main__":
    main()
