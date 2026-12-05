"""CPU/磁盘阻塞操作的线程池 offload 助手。

Worker/API 是单事件循环架构，同步的 CPU 重活（PDF/DOCX 解析渲染）或
磁盘 I/O 直接执行会冻结事件循环，饿死续租、恢复扫描等全部后台协程。
这里用专用小线程池而非默认池：默认池与 JWKS 拉取、产物落盘共享，
大文档解析一旦占满会拖垮所有 ``to_thread`` 用户；专用池排队即天然背压，
事件循环始终保持响应。

注意：``run_in_executor`` 不可取消已运行的线程——外层 ``wait_for``
超时只是放弃等待，线程继续跑完，结果被丢弃（线程没有 loop 引用，
不存在回写事件循环的路径）。
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import TypeVar

T = TypeVar("T")

_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="agentos-tool-cpu")


async def run_blocking(fn: Callable[[], T]) -> T:
    """把无参同步调用提交到专用线程池执行，事件循环不被阻塞。"""
    return await asyncio.get_running_loop().run_in_executor(_EXECUTOR, fn)
