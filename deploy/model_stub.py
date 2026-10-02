"""仅用于本地的确定性模型替身；不得用于生产环境或计费。"""

from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_MAX_BODY_BYTES = 64 * 1024


class ModelStubHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 - 遵循标准库处理器接口要求
        if self.path != "/health":
            self._reply(404, {"error": "not_found"})
            return
        self._reply(200, {"status": "ok"})

    def do_POST(self) -> None:  # noqa: N802 - 遵循标准库处理器接口要求
        if self.path != "/v1/chat/completions":
            self._reply(404, {"error": "not_found"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= _MAX_BODY_BYTES:
                # 先把 body 读完，再关连接，避免 Windows 上触发 ConnectionAbortedError
                self._drain_body(length)
                raise ValueError("body size out of range")
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict) or payload.get("model") != "agentos-test":
                raise ValueError("unsupported model")
            if not isinstance(payload.get("messages"), list) or not payload["messages"]:
                raise ValueError("messages required")
            if payload.get("stream", False) is not False:
                raise ValueError("streaming unsupported")
        except (ValueError, UnicodeError, json.JSONDecodeError):
            self._reply(400, {"error": "invalid_test_request"})
            return
        self._reply(
            200,
            {
                "id": "local-stub",
                "object": "chat.completion",
                "model": "agentos-test",
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": "agentos-local-stub"},
                        "finish_reason": "stop",
                    }
                ],
            },
        )

    def _reply(self, status: int, payload: dict[str, object]) -> None:
        content = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def _drain_body(self, declared_length: int) -> None:
        """读取并丢弃请求体，防止 Windows 上提前关闭连接触发 ConnectionAbortedError。

        只在 Content-Length 超限时调用，最多读 _MAX_BODY_BYTES + 1 字节，避免被恶意
        超大 body 拖住；剩余部分由 TCP 栈在连接关闭时自动丢弃。
        """
        to_read = min(declared_length, _MAX_BODY_BYTES + 1)
        if to_read > 0:
            self.rfile.read(to_read)

    def log_message(self, format: str, *args: object) -> None:
        # 本地测试不得记录请求内容或提示词。
        return


if __name__ == "__main__":
    host = os.environ.get("AGENTOS_STUB_HOST", "127.0.0.1")
    port = int(os.environ.get("AGENTOS_STUB_PORT", "58080"))
    with ThreadingHTTPServer((host, port), ModelStubHandler) as server:
        server.serve_forever()
