"""AgentOS Worker 进程入口。"""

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
from agentos.bootstrap.process import configure_logging


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="启动 AgentOS Worker 进程。")
    parser.add_argument("--health-check", action="store_true", help="打印就绪状态并退出")
    return parser


async def _run(args: argparse.Namespace) -> int:
    config = AppConfig.from_env()
    configure_logging(config.log_level)
    container = build_container(config)

    if args.health_check:
        import json

        health = container.health_service.check().as_dict()
        health["process_role"] = "worker"
        print(json.dumps(health, ensure_ascii=False, sort_keys=True))
        return 0

    # 启动完整 Worker（OutboxRelay + RecoveryScanner）
    from agentos.worker.runner import run_worker

    await run_worker(config)
    return 0


def main(argv: list[str] | None = None) -> int:
    """运行 Worker 启动入口。"""

    args = _parser().parse_args(argv)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
