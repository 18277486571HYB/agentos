"""Egress Proxy 代理注密网关：凭证不出代理、防 SSRF、防密钥回显。

工作机制：
1. 每次沙箱执行按需拉起一次性本地代理，生成 256-bit 随机一次性 ``proxy_token``；
2. 沙箱内代码无任何明文凭证，仅请求 ``http://<proxy>/proxy/<cred_name>?url=<target>``
   并携带 ``X-AgentOS-Proxy-Token``；
3. 代理校验：① Token 合法；② 目标主机在凭证 ``allowed_hosts`` 白名单内；
   ③ 目标 DNS 解析出的 IP 全部为公网地址（拒绝回环/内网/云元数据 IP 防 SSRF，
   且禁用自动跨主机重定向防跳转绕过）；
4. 校验通过后在内存中动态注入真实凭证并转发，返回沙箱前再次擦除响应里可能回显的密钥；
5. 执行结束在 ``__aexit__`` 中立即原地清零全部内存凭证缓冲区并关闭服务器。
"""

from __future__ import annotations

import asyncio
import base64
import hmac
import ipaddress
import logging
import secrets
import socket
from collections.abc import Iterable
from dataclasses import dataclass
from types import TracebackType
from urllib.parse import parse_qs, quote, unquote, urlencode, urlparse, urlunparse

import httpx

from agentos.domain.sandbox import CredentialInjectionMode, _host_matches_pattern
from agentos.infrastructure.sandbox.envelope_crypto import zero_bytearray
from agentos.infrastructure.sandbox.redactor import OutputRedactor

LOGGER = logging.getLogger(__name__)

_MAX_REQUEST_BODY_BYTES = 4 * 1024 * 1024
_MAX_HEADER_LINES = 64
_ALLOWED_METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"})
_SKIP_REQUEST_HEADERS = frozenset(
    {
        "host",
        "connection",
        "content-length",
        "transfer-encoding",
        "x-agentos-proxy-token",
        "authorization",
    }
)
_SKIP_RESPONSE_HEADERS = frozenset(
    {
        "connection",
        "transfer-encoding",
        "content-length",
        "content-encoding",
    }
)


@dataclass(slots=True)
class ProxyCredentialBinding:
    """沙箱代理在单次执行期间持有的已解封凭证绑定（退出即清零）。"""

    name: str
    allowed_hosts: tuple[str, ...]
    injection_mode: CredentialInjectionMode
    header_name: str
    secret_bytes: bytearray

    def matches_host(self, host: str) -> bool:
        return any(_host_matches_pattern(host, pattern) for pattern in self.allowed_hosts)

    def zeroize(self) -> None:
        zero_bytearray(self.secret_bytes)


def _is_forbidden_ip(ip_str: str) -> bool:
    """判断解析出的 IP 是否为回环、私网、链路本地（如 169.254.169.254）或保留地址。"""
    ip_obj = ipaddress.ip_address(ip_str)
    return bool(
        ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


async def _validate_public_target(url: str) -> tuple[str, str]:
    """校验目标 URL 合法性、协议与目标主机解析 IP（防止 SSRF）。"""
    parsed = urlparse(url)
    if parsed.scheme.lower() not in {"http", "https"}:
        raise PermissionError(f"代理仅允许 http/https 协议，已拒绝：{parsed.scheme!r}")
    hostname = (parsed.hostname or "").strip().lower()
    if not hostname:
        raise ValueError("目标 URL 缺少合法主机名")
    if hostname in {"localhost", "localhost.localdomain"} or hostname.endswith(".local"):
        raise PermissionError(f"禁止访问本机或内网保留域名：{hostname}")
    try:
        ip_literal = ipaddress.ip_address(hostname)
        if _is_forbidden_ip(str(ip_literal)):
            raise PermissionError(f"禁止访问非公网 IP 地址：{hostname}")
        return hostname, url
    except ValueError:
        pass

    port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    loop = asyncio.get_running_loop()
    try:
        infos = await loop.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise ConnectionError(f"目标域名解析失败（{hostname}）：{exc}") from exc

    resolved_ips = [str(info[4][0]) for info in infos if info[4]]
    if not resolved_ips:
        raise ConnectionError(f"目标域名未解析出任何有效地址：{hostname}")
    for ip_addr in resolved_ips:
        clean_ip = ip_addr.split("%", 1)[0]
        if _is_forbidden_ip(clean_ip):
            raise PermissionError(f"域名 {hostname} 解析到受限内网地址 {clean_ip}，已拒绝访问")
    return hostname, url


def _inject_credential(
    *,
    binding: ProxyCredentialBinding,
    target_url: str,
    headers: dict[str, str],
) -> tuple[str, dict[str, str]]:
    """把真实凭证注入出站请求头或查询参数。"""
    out_headers = dict(headers)
    secret_str = bytes(binding.secret_bytes).decode("utf-8", errors="strict")

    if binding.injection_mode is CredentialInjectionMode.BEARER:
        out_headers["Authorization"] = f"Bearer {secret_str}"
        return target_url, out_headers

    if binding.injection_mode is CredentialInjectionMode.HEADER:
        header_key = binding.header_name.strip() or "X-Api-Key"
        out_headers[header_key] = secret_str
        return target_url, out_headers

    if binding.injection_mode is CredentialInjectionMode.BASIC:
        encoded = (
            base64.b64encode(secret_str.encode("utf-8")).decode("ascii")
            if ":" in secret_str
            else secret_str
        )
        out_headers["Authorization"] = f"Basic {encoded}"
        return target_url, out_headers

    # QUERY 参数注入模式
    param_name = (
        binding.header_name.strip()
        if binding.header_name.strip() and binding.header_name.strip().lower() != "authorization"
        else "api_key"
    )
    parsed = urlparse(target_url)
    sep = "&" if parsed.query else ""
    new_query = f"{parsed.query}{sep}{quote(param_name, safe='')}={quote(secret_str, safe='')}"
    rebuilt = urlunparse(
        (parsed.scheme, parsed.netloc, parsed.path, parsed.params, new_query, parsed.fragment)
    )
    return rebuilt, out_headers


class SandboxEgressProxy:
    """受控本地 HTTP 出口注密代理。"""

    def __init__(
        self,
        bindings: Iterable[ProxyCredentialBinding],
        *,
        bind_host: str = "127.0.0.1",
        http_client: httpx.AsyncClient | None = None,
        allow_private_target_for_test: bool = False,
    ) -> None:
        self._bindings: dict[str, ProxyCredentialBinding] = {b.name: b for b in bindings}
        self._bind_host = bind_host
        self._external_client = http_client
        self._client: httpx.AsyncClient | None = None
        self._server: asyncio.Server | None = None
        self._token = secrets.token_urlsafe(32)
        self._port = 0
        self._allow_private_for_test = allow_private_target_for_test
        self._redactor = OutputRedactor(
            known_secrets=[b.secret_bytes for b in self._bindings.values()]
        )
        self.recorded_hosts: list[str] = []

    @property
    def token(self) -> str:
        return self._token

    @property
    def port(self) -> int:
        return self._port

    def base_url(self, *, host_override: str | None = None) -> str:
        host = host_override or self._bind_host
        return f"http://{host}:{self._port}"

    async def __aenter__(self) -> SandboxEgressProxy:
        self._client = self._external_client or httpx.AsyncClient(
            follow_redirects=False,
            timeout=httpx.Timeout(20.0),
        )
        self._server = await asyncio.start_server(
            self._handle_connection,
            host=self._bind_host,
            port=0,
        )
        sockets = self._server.sockets
        if not sockets:
            raise RuntimeError("沙箱 Egress Proxy 启动失败：未绑定监听套接字")
        self._port = int(sockets[0].getsockname()[1])
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        del exc_type, exc, tb
        await self.close()

    async def close(self) -> None:
        """停止代理并彻底清零内存中所有凭证字节。"""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        if self._client is not None and self._external_client is None:
            await self._client.aclose()
        self._client = None
        for binding in self._bindings.values():
            binding.zeroize()

    async def _send_http(
        self,
        writer: asyncio.StreamWriter,
        status: int,
        reason: str,
        body: bytes,
        *,
        headers: dict[str, str] | None = None,
    ) -> None:
        merged_headers = {"Content-Type": "text/plain; charset=utf-8", **(headers or {})}
        merged_headers["Content-Length"] = str(len(body))
        merged_headers["Connection"] = "close"
        lines = [f"HTTP/1.1 {status} {reason}"]
        for k, v in merged_headers.items():
            clean_k = k.replace("\r", "").replace("\n", "")
            clean_v = v.replace("\r", "").replace("\n", "")
            lines.append(f"{clean_k}: {clean_v}")
        raw_head = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1")
        writer.write(raw_head + body)
        await writer.drain()

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            raw_line = await asyncio.wait_for(reader.readline(), timeout=10.0)
            if not raw_line:
                return
            parts = raw_line.decode("latin-1").strip().split(" ")
            if len(parts) < 2:
                await self._send_http(writer, 400, "Bad Request", b"invalid request line")
                return
            method = parts[0].upper()
            raw_target = parts[1]
            if method not in _ALLOWED_METHODS:
                await self._send_http(writer, 405, "Method Not Allowed", b"method not allowed")
                return

            req_headers: dict[str, str] = {}
            for _ in range(_MAX_HEADER_LINES):
                hline = await asyncio.wait_for(reader.readline(), timeout=10.0)
                if not hline or hline in {b"\r\n", b"\n"}:
                    break
                decoded = hline.decode("latin-1").strip()
                if ":" in decoded:
                    k, v = decoded.split(":", 1)
                    req_headers[k.strip().lower()] = v.strip()

            token_header = req_headers.get("x-agentos-proxy-token", "")
            if not hmac.compare_digest(token_header, self._token):
                await self._send_http(writer, 401, "Unauthorized", b"invalid proxy token")
                return

            content_len = int(req_headers.get("content-length") or "0")
            if content_len < 0 or content_len > _MAX_REQUEST_BODY_BYTES:
                await self._send_http(writer, 413, "Payload Too Large", b"request body too large")
                return
            body = await reader.readexactly(content_len) if content_len > 0 else b""

            parsed_proxy = urlparse(raw_target)
            path = parsed_proxy.path.lstrip("/")
            if not path.startswith("proxy/"):
                await self._send_http(
                    writer, 404, "Not Found", b"route must be /proxy/<credential>"
                )
                return
            cred_name = unquote(path[len("proxy/") :])
            binding = self._bindings.get(cred_name)
            if binding is None:
                await self._send_http(
                    writer,
                    404,
                    "Not Found",
                    f"未绑定沙箱凭证：{cred_name}".encode(),
                )
                return

            query_map = parse_qs(parsed_proxy.query)
            target_urls = query_map.get("url")
            if not target_urls or not target_urls[0]:
                await self._send_http(writer, 400, "Bad Request", b"missing url query parameter")
                return
            target_url = target_urls[0]

            try:
                if self._allow_private_for_test:
                    parsed_t = urlparse(target_url)
                    hostname = (parsed_t.hostname or "").strip().lower()
                    if parsed_t.scheme.lower() not in {"http", "https"} or not hostname:
                        raise PermissionError("非法测试目标 URL")
                else:
                    hostname, target_url = await _validate_public_target(target_url)
            except PermissionError as exc:
                await self._send_http(writer, 403, "Forbidden", str(exc).encode("utf-8"))
                return
            except (ValueError, ConnectionError) as exc:
                await self._send_http(writer, 502, "Bad Gateway", str(exc).encode("utf-8"))
                return

            if not binding.matches_host(hostname):
                await self._send_http(
                    writer,
                    403,
                    "Forbidden",
                    f"目标主机 {hostname} 不在凭证 {cred_name} 的白名单内".encode(),
                )
                return

            forward_headers = {
                k: v for k, v in req_headers.items() if k not in _SKIP_REQUEST_HEADERS
            }
            signed_url, signed_headers = _inject_credential(
                binding=binding, target_url=target_url, headers=forward_headers
            )
            assert self._client is not None
            upstream_resp = await self._client.request(
                method=method,
                url=signed_url,
                headers=signed_headers,
                content=body,
            )
            if hostname not in self.recorded_hosts:
                self.recorded_hosts.append(hostname)

            safe_resp_headers = {
                k: self._redactor.redact(v, include_pii=False).text
                for k, v in upstream_resp.headers.items()
                if k.lower() not in _SKIP_RESPONSE_HEADERS
            }
            # 若为文本类响应则强制擦除任何回显凭证；二进制直传但仍剥离已知字面量
            resp_bytes = upstream_resp.content
            try:
                decoded_text = resp_bytes.decode("utf-8")
                redacted = self._redactor.redact(decoded_text, include_pii=False)
                out_bytes = redacted.text.encode("utf-8")
            except UnicodeDecodeError:
                out_bytes = resp_bytes

            await self._send_http(
                writer,
                upstream_resp.status_code,
                upstream_resp.reason_phrase or "OK",
                out_bytes,
                headers=safe_resp_headers,
            )
        except Exception as exc:
            LOGGER.warning("沙箱 Egress Proxy 处理请求异常：%s", exc)
            try:
                await self._send_http(writer, 502, "Bad Gateway", b"egress proxy error")
            except OSError:
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except OSError:
                pass


def build_proxy_url_for_query(credential_name: str, target_url: str) -> str:
    """构造辅助路径字符串（供帮助脚本或日志展示，不含任何密钥）。"""
    return f"/proxy/{quote(credential_name, safe='')}?{urlencode({'url': target_url})}"
