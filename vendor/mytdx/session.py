"""7709 TCP 会话：连接、握手、请求-响应、粘包处理、心跳。"""

from __future__ import annotations

import json
import socket
import time
from pathlib import Path
from typing import Any

from .exceptions import (
    ConnectTimeoutError,
    ConnectionClosedError,
    FrameError,
    ProtocolError,
    ResponseTimeoutError,
    TransportError,
)
from .frame import (
    RESPONSE_HEADER_SIZE,
    Response,
    decode_response,
    encode_request,
)

REQUEST_HEADER_SIZE = 12
MSG_ID_HANDSHAKE = 0x000D
MSG_ID_HEARTBEAT = 0x0004

_SERVERS_PATH = Path(__file__).parent / "tdx_server.json"
_MONEY_FLOW_SERVERS_PATH = Path(__file__).parent / "money_flow_servers.json"


def load_servers(money_flow: bool = False) -> list[tuple[str, int]]:
    path = _MONEY_FLOW_SERVERS_PATH if money_flow else _SERVERS_PATH
    data = json.loads(path.read_text(encoding="utf-8"))
    hosts: list[tuple[str, int]] = []
    for item in data.get("hosts", []):
        host, _, port = item.partition(":")
        hosts.append((host, int(port or 7709)))
    return hosts


class TdxSession:
    """单个 7709 连接。线程不安全；并发请各开一个会话。"""

    def __init__(
        self,
        host: str,
        port: int = 7709,
        timeout: float = 8.0,
    ) -> None:
        if not 0.1 <= timeout <= 120:
            raise ValueError(
                f"timeout must be in 0.1..120 seconds, got {timeout!r}"
            )
        self.host = host
        self.port = port
        self.timeout = timeout
        self._sock: socket.socket | None = None
        self._buffer = b""
        self._msg_counter = 0
        self.handshake_info: Response | None = None

    # ---- 连接管理 ----

    def connect(self) -> None:
        if self._sock is not None:
            return
        try:
            sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        except (socket.timeout, TimeoutError) as exc:
            raise ConnectTimeoutError(
                f"connect {self.host}:{self.port} timed out after {self.timeout}s"
            ) from exc
        except OSError as exc:
            raise TransportError(f"connect {self.host}:{self.port} failed: {exc}") from exc
        sock.settimeout(self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._sock = sock
        self._buffer = b""
        try:
            self.handshake()
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            finally:
                self._sock = None
                self._buffer = b""

    def __enter__(self) -> "TdxSession":
        self.connect()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ---- msg_id ----

    def _next_msg_id(self, msg_type: int) -> int:
        # 运行时用随机密钥置换生成；此处用简单自增 + 0x30000000 基址，
        # 服务器只要求回程 msg_id 匹配，不校验具体值。
        self._msg_counter += 1
        if self._msg_counter > 0xFFFF:
            self._msg_counter = 1
        return 0x30000000 | self._msg_counter

    # ---- 底层收发 ----

    def _recv_more(self) -> None:
        assert self._sock is not None
        try:
            chunk = self._sock.recv(65536)
        except (socket.timeout, TimeoutError) as exc:
            raise ResponseTimeoutError(
                f"no response from {self.host}:{self.port} within {self.timeout}s"
            ) from exc
        except OSError as exc:
            raise ConnectionClosedError(f"recv from {self.host}:{self.port} failed: {exc}") from exc
        if not chunk:
            raise ConnectionClosedError(
                f"connection closed by server {self.host}:{self.port}"
            )
        self._buffer += chunk

    def _read_frame(self) -> Response:
        # 响应头 16B；zip_length = 压缩体字节数，length = 解压后长度
        while True:
            if len(self._buffer) >= RESPONSE_HEADER_SIZE:
                zip_length = int.from_bytes(self._buffer[12:14], "little")
                length = int.from_bytes(self._buffer[14:16], "little")
                body_need = zip_length if zip_length != length else length
                if len(self._buffer) >= RESPONSE_HEADER_SIZE + body_need:
                    raw = self._buffer[: RESPONSE_HEADER_SIZE + body_need]
                    self._buffer = self._buffer[RESPONSE_HEADER_SIZE + body_need :]
                    return decode_response(raw)
            self._recv_more()

    # ---- 握手与心跳 ----

    def handshake(self) -> dict[str, Any]:
        response = self.request(MSG_ID_HANDSHAKE, 0x000D, b"\x01")
        self.handshake_info = response
        return {"server_datetime": response.body[:8].hex(), "raw_len": len(response.body)}

    def heartbeat(self) -> Response:
        return self.request(MSG_ID_HEARTBEAT, 0x0004, b"")

    # ---- 命令 ----

    def request(self, msg_id: int, msg_type: int, payload: bytes) -> Response:
        if self._sock is None:
            raise TransportError(f"session to {self.host}:{self.port} is not connected")
        self._sock.sendall(encode_request(msg_id, msg_type, payload))
        response = self._read_frame()
        if response.msg_id != msg_id:
            # 服务器回程 msg_id 必须与请求一致
            raise FrameError(
                f"response msg_id {response.msg_id:#x} != request {msg_id:#x}"
            )
        return response


def connect_any(
    money_flow: bool = False,
    timeout: float = 8.0,
    max_attempts: int | None = None,
    use_ranking: bool = True,
    probe: bool = False,
) -> TdxSession:
    """按延迟排名依次尝试服务器列表直至成功握手。

    全部失败时抛出**最后一个**错误本身（保留 ``ConnectionClosedError`` /
    ``ConnectTimeoutError`` / ``ResponseTimeoutError`` 等具体类型），
    并把尝试过的节点数写进消息，便于调用方决定重试策略。

    :param use_ranking: 用上次持久化排名重排候选（零网络开销）；
        无缓存时等价于原配置顺序。
    :param probe: 先并发探测全部候选并持久化排名，再按新排名连接。
        适合首次安装或主站大幅更换后手动触发；日常冷启动设 False。
    """
    servers = load_servers(money_flow)
    if probe or use_ranking:
        from .hosts import probe_hosts, rank_hosts_from_cache
        ranked_strs = [f"{h}:{p}" for h, p in servers]
        if probe:
            probe_hosts(ranked_strs, persist=True)
        ordered_strs = rank_hosts_from_cache(ranked_strs)
        lookup = {f"{h}:{p}": (h, p) for h, p in servers}
        servers = [lookup[s] for s in ordered_strs if s in lookup]
    if max_attempts:
        servers = servers[:max_attempts]
    last_error: Exception | None = None
    attempted = 0
    for host, port in servers:
        attempted += 1
        session = TdxSession(host, port, timeout=timeout)
        try:
            session.connect()
            return session
        except (OSError, FrameError, TransportError, ProtocolError) as exc:
            last_error = exc
            session.close()
    if last_error is None:
        raise TransportError("no servers configured")
    raise type(last_error)(
        f"all {attempted} servers failed, last: {last_error}"
    ) from last_error
