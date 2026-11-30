"""可注入传输：离线测试与黄金夹具回放。

`QuoteClient` 只依赖会话的四个成员（``timeout`` / ``connect`` / ``close`` /
``_next_msg_id`` / ``request``）。本模块提供两个替身，使**整条上层链路**
（payload 构造 → 响应解析 → 数据模型）都能在没有网络的情况下被验证：

* :class:`InMemoryTransport` —— 按 ``msg_type`` 注册应答，用于单元测试。
* :class:`FixtureTransport` —— 回放仓库自带的 7709 黄金抓包，
  真实字节进、真实字节出，但零网络。

::

    from mytdx import QuoteClient, FixtureTransport

    transport = FixtureTransport.from_fixtures("tests/fixtures/7709")
    with QuoteClient(session=transport) as client:
        snaps = client.get_snapshot(["sz000001"])   # 来自抓包，不走网络

Rust 连接池（``mytdx_native.NativePool``）不实现本协议接口；它返回
``(msg_id, body)`` 二元组，需要自行解析。本模块只服务 Python 会话路径。
"""

from __future__ import annotations

import json
import struct
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .exceptions import ConnectionClosedError, ProtocolError, ResponseTimeoutError
from .frame import Response, decode_response

__all__ = [
    "InMemoryTransport",
    "FixtureTransport",
    "FixtureCase",
    "TransportCall",
    "decode_typed",
]

# 7709 请求帧头：<BIBHHH> = 前缀, msg_id, control, size, size, msg_type
_REQUEST_HEADER = struct.Struct("<BIBHHH")
_REQUEST_HEADER_SIZE = _REQUEST_HEADER.size
# 响应帧里 msg_id 的字节偏移（魔数 4B + control 1B）
_RESPONSE_MSG_ID_OFFSET = 5


@dataclass
class TransportCall:
    """一次 ``request`` 的记录，供测试断言。"""

    msg_id: int
    msg_type: int
    payload: bytes

    @property
    def msg_type_hex(self) -> str:
        return f"0x{self.msg_type:04X}"


Responder = Any  # bytes | Response | Callable[[bytes], Any]


class InMemoryTransport:
    """内存传输：注册 ``msg_type`` → 应答。

    :param timeout: 仅作为属性暴露给 ``QuoteClient``（用于克隆会话）。
    :param strict: 未注册的 ``msg_type`` 是否抛 ``ConnectionClosedError``。
        默认 ``True``（快速暴露测试遗漏）；设 ``False`` 时返回空 body。
    """

    def __init__(self, timeout: float = 8.0, *, strict: bool = True) -> None:
        self.timeout = timeout
        self.strict = strict
        self._handlers: dict[int, list[tuple[bytes | None, Responder]]] = {}
        self._calls: list[TransportCall] = []
        self._connected = False
        self._msg_counter = 0
        self._lock = threading.Lock()

    # ------------------------------------------------------------ 生命周期

    def connect(self) -> None:
        self._connected = True

    def close(self) -> None:
        self._connected = False

    def __enter__(self) -> "InMemoryTransport":
        self.connect()
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def clone(self) -> "InMemoryTransport":
        """复制一份同注册表的传输（``QuoteClient(workers>1)`` 需要）。

        克隆体共享同一个 handler 注册表但拥有独立的连接状态与调用记录。
        若本体已连接，克隆体也直接可用（``QuoteClient`` 不会替它再 connect）。
        """
        twin = type(self).__new__(type(self))
        twin.timeout = self.timeout
        twin.strict = self.strict
        twin._handlers = self._handlers  # 共享注册表
        twin._calls = []
        twin._connected = self._connected
        twin._msg_counter = 0
        twin._lock = threading.Lock()
        return twin

    # ------------------------------------------------------------ 注册

    def register(
        self,
        msg_type: int,
        responder: Responder,
        *,
        payload: bytes | None = None,
        replace: bool = True,
    ) -> "InMemoryTransport":
        """注册应答。

        :param msg_type: 7709 命令号，如 ``0x054C``。
        :param responder: ``bytes``（响应 body）/ ``Response`` /
            可调用对象 ``(payload) -> bytes | Response``。
        :param payload: 精确匹配的请求 payload；``None`` 表示匹配该命令的任意请求。
        :param replace: 同 ``(msg_type, payload)`` 是否覆盖已有注册。
        """
        with self._lock:
            entries = self._handlers.setdefault(msg_type, [])
            if replace:
                entries = [
                    (p, r) for (p, r) in entries if not _same_payload(p, payload)
                ]
                self._handlers[msg_type] = entries
            entries.append((payload, responder))
        return self

    def register_many(self, mapping: dict[int, Responder]) -> "InMemoryTransport":
        for msg_type, responder in mapping.items():
            self.register(msg_type, responder)
        return self

    def unregister(self, msg_type: int) -> None:
        with self._lock:
            self._handlers.pop(msg_type, None)

    def registered_types(self) -> list[int]:
        return sorted(self._handlers)

    # ------------------------------------------------------------ 调用记录

    @property
    def calls(self) -> list[TransportCall]:
        return list(self._calls)

    def calls_for(self, msg_type: int) -> list[TransportCall]:
        return [c for c in self._calls if c.msg_type == msg_type]

    def clear_calls(self) -> None:
        self._calls.clear()

    @property
    def request_count(self) -> int:
        return len(self._calls)

    # ------------------------------------------------------------ 会话接口

    def _next_msg_id(self, msg_type: int = 0) -> int:
        self._msg_counter += 1
        if self._msg_counter > 0xFFFF:
            self._msg_counter = 1
        return 0x30000000 | self._msg_counter

    def request(self, msg_id: int, msg_type: int, payload: bytes) -> Response:
        if not self._connected:
            raise ConnectionClosedError("in-memory transport is not connected")
        self._calls.append(TransportCall(msg_id=msg_id, msg_type=msg_type, payload=payload))

        responder = self._resolve(msg_type, payload)
        if responder is None:
            if self.strict:
                raise ConnectionClosedError(
                    f"no in-memory handler for msg_type {msg_type:#06x} "
                    f"(payload {len(payload)}B); register it or pass strict=False"
                )
            return Response(msg_id=msg_id, msg_type=msg_type, body=b"")

        if callable(responder) and not isinstance(responder, Response):
            responder = responder(payload)
        if isinstance(responder, Response):
            return Response(
                msg_id=msg_id,
                msg_type=responder.msg_type,
                body=responder.body,
                compressed=responder.compressed,
            )
        if isinstance(responder, (bytes, bytearray, memoryview)):
            return Response(msg_id=msg_id, msg_type=msg_type, body=bytes(responder))
        raise ProtocolError(
            f"handler for {msg_type:#06x} returned {type(responder).__name__}; "
            "expected bytes, Response or callable"
        )

    def _resolve(self, msg_type: int, payload: bytes) -> Responder | None:
        entries = self._handlers.get(msg_type)
        if not entries:
            return None
        for registered_payload, responder in entries:
            if registered_payload is not None and registered_payload == payload:
                return responder
        for registered_payload, responder in entries:
            if registered_payload is None:
                return responder
        # 有该命令的注册但 payload 都不匹配 → 视作未命中
        return None


def _same_payload(left: bytes | None, right: bytes | None) -> bool:
    if left is None or right is None:
        return left is right
    return left == right


@dataclass
class FixtureCase:
    """一个黄金抓包 case。

    :param name: 命令目录名，如 ``klines``（= metadata 的 ``registry_key``）。
    :param case: 用例名，如 ``normal`` / ``max_page_empty`` / ``truncated_record``。
    :param msg_type: 7709 命令号（从 ``request.bin`` 头解出）。
    :param payload: 请求 payload（``request.bin`` 去掉 12 字节头）。
    :param response: ``response.bin`` 原始字节。
    :param params: ``request.json`` 解码后的请求参数字典（含 code/period/start/count…）。
    :param metadata: ``metadata.json`` 原始 dict（含 ``command_code`` / ``message_id``）。
    """

    name: str
    case: str
    msg_type: int
    payload: bytes
    response: bytes
    params: dict[str, Any] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def key(self) -> str:
        return f"{self.name}/{self.case}"

    @property
    def msg_type_hex(self) -> str:
        return f"0x{self.msg_type:04X}"

    @property
    def expects_error(self) -> bool:
        """``expected.json`` 标为错误的用例（故意坏帧），回放时应抛异常。"""
        return bool(self.metadata.get("expects_error"))


def decode_typed(node: Any) -> Any:
    """解码 eltdx 抓包用的 ``{"$type": ..., "items"/"value": ...}`` 包装。"""
    if not isinstance(node, dict):
        return node
    kind = node.get("$type")
    if kind is None:
        return {k: decode_typed(v) for k, v in node.items()}
    if kind == "dict":
        return {decode_typed(k): decode_typed(v) for k, v in node.get("items") or []}
    if kind == "list":
        return [decode_typed(v) for v in node.get("items") or []]
    if kind in ("str", "int", "float", "bool", "none"):
        raw = node.get("value")
        if kind == "int":
            return int(raw) if raw is not None else 0
        if kind == "float":
            return float(raw) if raw is not None else 0.0
        if kind == "bool":
            return str(raw).lower() in ("1", "true", "yes")
        if kind == "none":
            return None
        return raw
    return node


class FixtureTransport(InMemoryTransport):
    """回放 7709 黄金抓包。

    抓包目录结构（与 eltdx ``tests/fixtures/7709`` 一致）::

        <root>/<command>/<case>/request.bin
        <root>/<command>/<case>/response.bin
        <root>/<command>/<case>/request.json    # 解码后的请求参数
        <root>/<command>/<case>/metadata.json   # command_code / message_id

    匹配顺序：先按 ``(msg_type, payload)`` 精确匹配；未命中且该 ``msg_type``
    只有一个 case 时用该 case；多个 case 时优先 ``normal``。

    响应里的 ``msg_id`` 会被改写成**本次请求的** ``msg_id``（抓包里的原始值来自
    录制时，直接回放会导致回程校验失败）。

    回放要求**发起与原抓包相同的请求**——用 ``case.params`` 拿到原始参数::

        t = FixtureTransport.from_fixtures("tests/fixtures/7709")
        case = t.case("klines", "normal")
        with QuoteClient(session=t) as c:
            series = c.get_klines(**case.params)
    """

    def __init__(self, timeout: float = 8.0, *, strict: bool = True) -> None:
        super().__init__(timeout, strict=strict)
        self._cases: list[FixtureCase] = []
        self._by_type: dict[int, list[FixtureCase]] = {}
        self._by_key: dict[str, FixtureCase] = {}
        self._sources: list[Path] = []
        self._pinned: FixtureCase | None = None

    # ------------------------------------------------------------ 加载

    @classmethod
    def from_fixtures(
        cls, root: str | Path, *, timeout: float = 8.0, strict: bool = True
    ) -> "FixtureTransport":
        transport = cls(timeout, strict=strict)
        transport.load(root)
        return transport

    def load(self, root: str | Path) -> int:
        """载入目录下全部 case，返回载入数量。"""
        base = Path(root)
        if not base.is_dir():
            raise FileNotFoundError(f"fixture root is not a directory: {base}")

        loaded = 0
        for request_path in sorted(base.glob("*/*/request.bin")):
            case_dir = request_path.parent
            response_path = case_dir / "response.bin"
            if not response_path.is_file():
                continue
            raw_request = request_path.read_bytes()
            msg_type, payload = _split_request(raw_request, request_path)
            metadata = _read_json(case_dir / "metadata.json")
            self._add(
                FixtureCase(
                    name=case_dir.parent.name,
                    case=case_dir.name,
                    msg_type=msg_type,
                    payload=payload,
                    response=response_path.read_bytes(),
                    params=decode_typed(
                        _read_json(case_dir / "request.json")
                        or metadata.get("request_context")
                    )
                    or {},
                    metadata=metadata,
                )
            )
            loaded += 1
        if loaded:
            self._sources.append(base)
        return loaded

    def _add(self, case: FixtureCase) -> None:
        self._cases.append(case)
        self._by_type.setdefault(case.msg_type, []).append(case)
        self._by_key[case.key] = case

    def clear(self) -> None:
        self._cases.clear()
        self._by_type.clear()
        self._by_key.clear()
        self._sources.clear()

    def clone(self) -> "FixtureTransport":
        """复制一份共享 case 表的回放传输。"""
        twin = type(self).__new__(type(self))
        twin.timeout = self.timeout
        twin.strict = self.strict
        twin._handlers = self._handlers
        twin._calls = []
        twin._connected = False
        twin._msg_counter = 0
        twin._lock = threading.Lock()
        twin._cases = self._cases          # 共享
        twin._by_type = self._by_type      # 共享
        twin._by_key = self._by_key        # 共享
        twin._sources = self._sources      # 共享
        twin._connected = self._connected
        twin._pinned = self._pinned
        return twin

    # ------------------------------------------------------------ 元信息

    @property
    def cases(self) -> list[FixtureCase]:
        return list(self._cases)

    def case(self, name: str, case: str = "normal") -> FixtureCase:
        """按 ``<命令>/<用例>`` 取一个 case，不存在时抛 ``KeyError``。"""
        try:
            return self._by_key[f"{name}/{case}"]
        except KeyError:
            available = ", ".join(sorted(self._by_key)) or "(空)"
            raise KeyError(f"no fixture case {name}/{case}; available: {available}") from None

    def cases_for(self, name: str) -> list[FixtureCase]:
        """某命令下的全部 case（含异常用例）。"""
        return [c for c in self._cases if c.name == name]

    def command_names(self) -> list[str]:
        return sorted({c.name for c in self._cases})

    @property
    def covered_types(self) -> list[int]:
        return sorted(self._by_type)

    @property
    def sources(self) -> list[Path]:
        return list(self._sources)

    def describe(self) -> dict[str, Any]:
        return {
            "cases": len(self._cases),
            "commands": len(self._by_type),
            "sources": [str(p) for p in self._sources],
            "covered": [f"0x{t:04X}" for t in self.covered_types],
        }

    # ------------------------------------------------------------ 回放

    def request(self, msg_id: int, msg_type: int, payload: bytes) -> Response:
        if not self._connected:
            raise ConnectionClosedError("fixture transport is not connected")
        self._calls.append(TransportCall(msg_id=msg_id, msg_type=msg_type, payload=payload))

        case = self._match(msg_type, payload)
        if case is None:
            if self.strict:
                raise ConnectionClosedError(
                    f"no fixture for msg_type {msg_type:#06x} "
                    f"payload {len(payload)}B"
                )
            return Response(msg_id=msg_id, msg_type=msg_type, body=b"")
        return _replay(case.response, msg_id)

    def _match(self, msg_type: int, payload: bytes) -> FixtureCase | None:
        if self._pinned is not None and self._pinned.msg_type == msg_type:
            return self._pinned
        candidates = self._by_type.get(msg_type)
        if not candidates:
            return None
        for case in candidates:
            if case.payload == payload:
                return case
        if len(candidates) == 1:
            return candidates[0]
        # 多 case 且 payload 都不匹配：退化为「normal」优先
        for case in candidates:
            if case.case == "normal":
                return case
        return candidates[0]

    # ------------------------------------------------------------ 用例钉选

    def pin(self, key: str) -> "FixtureTransport":
        """把某个 case 钉住，使其优先于 payload 匹配。

        必要性：多个 case 可能共用同一请求 payload（如 ``snapshots/normal`` 与
        ``snapshots/truncated_record``），此时按 payload 无法区分，
        错误路径的用例永远选不到。钉选后可显式验证异常分支::

            t.pin("snapshots/truncated_record")
            with pytest.raises(...):
                client.get_snapshot(["sz000001"])
            t.unpin()

        :param key: ``"<命令>/<用例>"``，如 ``"heartbeat/bad_compression"``。
        """
        name, _, case = key.partition("/")
        self._pinned = self.case(name, case or "normal")
        return self

    def unpin(self) -> "FixtureTransport":
        self._pinned = None
        return self

    @property
    def pinned(self) -> str | None:
        return self._pinned.key if self._pinned is not None else None

    def use_case(self, key: str) -> _PinnedCase:
        """``with transport.use_case("snapshots/truncated_record"):`` 临时钉选。"""
        return _PinnedCase(self, key)


class _PinnedCase:
    """``FixtureTransport.use_case()`` 的上下文管理器。"""

    def __init__(self, transport: FixtureTransport, key: str) -> None:
        self._transport = transport
        self._key = key
        self._previous: FixtureCase | None = None

    def __enter__(self) -> FixtureTransport:
        self._previous = self._transport._pinned
        self._transport.pin(self._key)
        return self._transport

    def __exit__(self, *exc: object) -> None:
        self._transport._pinned = self._previous


def _read_json(path: Path) -> dict:
    if not path.is_file():
        return {}
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}
    return loaded if isinstance(loaded, dict) else {}


def _split_request(raw: bytes, source: Path) -> tuple[int, bytes]:
    if len(raw) < _REQUEST_HEADER_SIZE:
        raise ProtocolError(f"{source}: request frame too short ({len(raw)}B)")
    _prefix, _msg_id, _control, _size, _size2, msg_type = _REQUEST_HEADER.unpack_from(raw)
    return msg_type, raw[_REQUEST_HEADER_SIZE:]


def _replay(raw_response: bytes, msg_id: int) -> Response:
    """把抓包响应里的 msg_id 改写成本次请求的 msg_id 后解码。"""
    patched = bytearray(raw_response)
    if len(patched) < _RESPONSE_MSG_ID_OFFSET + 4:
        raise ProtocolError(f"fixture response too short ({len(raw_response)}B)")
    patched[_RESPONSE_MSG_ID_OFFSET : _RESPONSE_MSG_ID_OFFSET + 4] = struct.pack(
        "<I", msg_id
    )
    return decode_response(bytes(patched))
