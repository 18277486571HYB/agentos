"""AgentOS Worker 进程入口。"""

from __future__ import annotations

import argparse
import asyncio
import sys

from agentos.bootstrap.config import AppConfig
from agentos.bootstrap.container import build_container
from agentos.bootstrap.process import configure_logging, wait_for_shutdown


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
