"""AgentOS 本地统一启动入口。

默认同时启动 API 和 Worker。两个角色仍然是独立进程，便于分别重启和回收，
但本地开发者只需要执行本文件，不需要记忆多个模块入口。
"""

from __future__ import annotations

import argparse
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit

PROJECT_ROOT = Path(__file__).resolve().parent
ENV_FILE = PROJECT_ROOT / ".env"


def _load_env_file(path: Path) -> None:
    """加载本地环境文件，保留命令行环境变量优先级。"""

    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        name = name.strip()
        value = value.strip().strip('"').strip("'")
        if name and name not in os.environ:
            os.environ[name] = value


def _endpoint_from_url(value: str, name: str) -> tuple[str, int]:
    """从 URL 中提取 TCP 探测地址。"""

    parsed = urlsplit(value)
    if not parsed.hostname or parsed.port is None:
        raise ValueError(f"{name} 必须是包含 host 和 port 的 URL：{value!r}")
    return parsed.hostname, parsed.port


def _grpc_endpoint(value: str) -> tuple[str, int]:
    """校验 AgentOS 使用的 gRPC endpoint 必须是 host:port。"""

    if "://" in value:
        raise ValueError(
            "AGENTOS_AI_PLATFORM_GRPC_ENDPOINT 必须使用 host:port 格式，"
            "不能包含 http:// 或 https://"
        )
    host, separator, port_text = value.rpartition(":")
    if not separator or not host or not port_text.isdigit():
        raise ValueError(
            f"AGENTOS_AI_PLATFORM_GRPC_ENDPOINT 必须使用 host:port 格式，当前值为 {value!r}"
        )
    port = int(port_text)
    if not 1 <= port <= 65535:
        raise ValueError(f"AGENTOS_AI_PLATFORM_GRPC_ENDPOINT 端口无效：{port}")
    return host.strip("[]"), port


def _check_port(label: str, host: str, port: int) -> str | None:
    """检查 TCP 端口；返回脱敏后的失败原因。"""

    try:
        with socket.create_connection((host, port), timeout=1.5):
            return None
    except OSError as exc:
        return f"{label} {host}:{port} 不可连接（{exc.strerror or exc.__class__.__name__}）"


def _check_dependencies() -> list[str]:
    """检查 AgentOS API/Worker 启动所需的本地依赖。"""

    required = {
        "AGENTOS_DATABASE_URL": os.environ.get("AGENTOS_DATABASE_URL", ""),
        "AGENTOS_RABBITMQ_URL": os.environ.get("AGENTOS_RABBITMQ_URL", ""),
        "AGENTOS_ES_URL": os.environ.get("AGENTOS_ES_URL", ""),
        "AGENTOS_AI_PLATFORM_GRPC_ENDPOINT": os.environ.get(
            "AGENTOS_AI_PLATFORM_GRPC_ENDPOINT", ""
        ),
    }
    errors: list[str] = []
    for name, value in required.items():
        if not value:
            errors.append(f"未配置 {name}")

    if errors:
        return errors

    endpoints: list[tuple[str, str, int]] = []
    try:
        db_host, db_port = _endpoint_from_url(required["AGENTOS_DATABASE_URL"], "数据库连接串")
        endpoints.append(("PostgreSQL", db_host, db_port))
        rabbit_host, rabbit_port = _endpoint_from_url(
            required["AGENTOS_RABBITMQ_URL"], "RabbitMQ 连接串"
        )
        endpoints.append(("RabbitMQ", rabbit_host, rabbit_port))
        es_host, es_port = _endpoint_from_url(required["AGENTOS_ES_URL"], "Elasticsearch 地址")
        endpoints.append(("Elasticsearch", es_host, es_port))
        grpc_host, grpc_port = _grpc_endpoint(required["AGENTOS_AI_PLATFORM_GRPC_ENDPOINT"])
        endpoints.append(("AI 中台 gRPC", grpc_host, grpc_port))
    except ValueError as exc:
        errors.append(str(exc))
        return errors

    for label, host, port in endpoints:
        failure = _check_port(label, host, port)
        if failure:
            errors.append(failure)

    return errors


def _build_command(role: str) -> list[str]:
    if role == "api":
        return [sys.executable, "-m", "agentos.api_main", "--serve"]
    return [sys.executable, "-m", "agentos.worker_main"]


def _terminate(processes: list[subprocess.Popen[bytes]]) -> None:
    """停止子进程并避免统一入口退出后遗留 API/Worker。"""

    active = [process for process in processes if process.poll() is None]
    for process in active:
        process.terminate()
    deadline = time.monotonic() + 10
    for process in active:
        remaining = max(0.0, deadline - time.monotonic())
        try:
            process.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def _set_pythonpath() -> None:
    """确保子进程可以导入 src，同时保留调用方已有的 PYTHONPATH。"""

    source_root = str(PROJECT_ROOT / "src")
    current = os.environ.get("PYTHONPATH", "")
    paths = [item for item in current.split(os.pathsep) if item]
    if source_root not in paths:
        paths.insert(0, source_root)
    os.environ["PYTHONPATH"] = os.pathsep.join(paths)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="启动 AgentOS API 和 Worker。")
    parser.add_argument("--api-only", action="store_true", help="只启动 AgentOS API")
    parser.add_argument("--worker-only", action="store_true", help="只启动 AgentOS Worker")
    parser.add_argument("--skip-dependency-check", action="store_true", help="跳过依赖端口检查")
    parser.add_argument("--check", action="store_true", help="只检查配置和依赖端口，不启动进程")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.api_only and args.worker_only:
        raise SystemExit("--api-only 和 --worker-only 不能同时使用")

    _load_env_file(ENV_FILE)
    _set_pythonpath()

    if not args.skip_dependency_check:
        errors = _check_dependencies()
        if errors:
            print("AgentOS 启动前检查失败：", file=sys.stderr)
            for error in errors:
                print(f"- {error}", file=sys.stderr)
            print("如需仅调试进程启动，可追加 --skip-dependency-check。", file=sys.stderr)
            return 2
        print("AgentOS 外部依赖检查通过。")

    if args.check:
        print("AgentOS 配置检查通过。")
        return 0

    roles = ["api"] if args.api_only else ["worker"] if args.worker_only else ["api", "worker"]
    processes: list[subprocess.Popen[bytes]] = []
    try:
        for role in roles:
            process = subprocess.Popen(
                _build_command(role), cwd=PROJECT_ROOT, env=os.environ.copy()
            )
            processes.append(process)
            print(f"AgentOS {role} 已启动，PID={process.pid}。")

        while True:
            for process in processes:
                return_code = process.poll()
                if return_code is not None:
                    if return_code != 0:
                        print(f"AgentOS 子进程异常退出，退出码={return_code}。", file=sys.stderr)
                    return return_code
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("收到停止信号，正在关闭 AgentOS API 和 Worker。")
        return 0
    finally:
        _terminate(processes)


if __name__ == "__main__":
    raise SystemExit(main())
