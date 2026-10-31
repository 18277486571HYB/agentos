"""AgentOS API 进程入口。"""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

# 在读取环境变量之前加载 .env 文件（本地开发专用，不覆盖已有环境变量）
try:
    from dotenv import load_dotenv

    _env_file = Path(__file__).resolve().parents[2] / ".env"
    if _env_file.exists():
        load_dotenv(_env_file, override=False)
except ImportError:
    pass

from agentos.bootstrap.config import AppConfig
from agentos.bootstrap.container import build_container
from agentos.bootstrap.process import configure_logging, wait_for_shutdown


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="启动 AgentOS API 进程。")
    parser.add_argument("--health-check", action="store_true", help="打印就绪状态并退出")
    parser.add_argument("--serve", action="store_true", help="以 uvicorn 启动 FastAPI HTTP 服务")
    return parser


def _serve(config: AppConfig) -> int:
    """以 uvicorn 启动 HTTP 服务。

    必须直接调用 uvicorn.run()，不能用 asyncio.run() 包裹——
    uvicorn.run() 内部自建事件循环，外包一层会触发
    "Runner.run() cannot be called from a running event loop"。
    """
    import uvicorn  # type: ignore[import-untyped]

    from agentos.bootstrap.api_factory import create_app

    app = create_app(config=config)
    uvicorn.run(
        app,
        host=config.host,
        port=config.api_port,
        log_level=config.log_level.lower(),
    )
    return 0


async def _run(args: argparse.Namespace) -> int:
    config = AppConfig.from_env()
    configure_logging(config.log_level)
    container = build_container(config)

    if args.health_check:
        import json

        print(
            json.dumps(
                container.health_service.check().as_dict(), ensure_ascii=False, sort_keys=True
            )
        )
        return 0

    await wait_for_shutdown("agentos-api")
    return 0


def main(argv: list[str] | None = None) -> int:
    """运行 API 启动入口。"""

    args = _parser().parse_args(argv)

    # --serve 走独立路径：uvicorn 自建事件循环，不能包在 asyncio.run() 里
    if args.serve:
        config = AppConfig.from_env()
        configure_logging(config.log_level)
        return _serve(config)

    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
