"""durable 预检哨兵异常：闸通过、endpoint 分派前的短路信号。

独立小模块避免 infra→runtime 反向 import：infrastructure/tools 的哨兵
实现 raise 本异常，runtime/persistent_agent_loop 的预检方法按类型捕获。
"""

from __future__ import annotations


class DurablePrecheckPassed(Exception):
    """durable 预检通过：全部闸已放行、真实工具未执行。"""
