"""7709 协议帧编解码。

请求头 12 字节:
  前缀 0x0C + msg_id u32 LE + control 0x01
  + (len(data)+2) u16 LE + (len(data)+2) u16 LE + msg_type u16 LE

响应头 16 字节:
  魔数 B1CB7400 + control + msg_id u32 LE + reserved u16 + msg_type u16
  + zip_length u16 + length u16；zip != length 时 body 为 zlib 压缩。
"""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass

from .exceptions import FrameError

MAGIC = b"\xb1\xcb\x74\x00"
PREFIX = 0x0C
CONTROL = 0x01

RESPONSE_HEADER_SIZE = 16

#: 帧头 length 为 u16，合法解压输出 ≤65535；超限必为异常响应。
MAX_FRAME_UNZIPPED_BYTES = 0xFFFF

__all__ = [
    "MAGIC",
    "PREFIX",
    "CONTROL",
    "RESPONSE_HEADER_SIZE",
    "FrameError",
    "Response",
    "encode_request",
    "decode_response",
]


def encode_request(msg_id: int, msg_type: int, payload: bytes = b"") -> bytes:
    if not 0 <= msg_id <= 0xFFFFFFFF:
        raise FrameError(f"msg_id out of range: {msg_id}")
    size = len(payload) + 2
    header = struct.pack(
        "<BIBHHH",
        PREFIX,
        msg_id,
        CONTROL,
        size,
        size,
        msg_type,
    )
    return header + payload


@dataclass
class Response:
    msg_id: int
    msg_type: int
    body: bytes
    compressed: bool = False


def decode_response(data: bytes) -> Response:
    if len(data) < RESPONSE_HEADER_SIZE:
        raise FrameError(f"response too short: {len(data)}")
    magic = data[:4]
    if magic != MAGIC:
        raise FrameError(f"bad magic: {magic.hex()}")
    control = data[4]
    msg_id = struct.unpack_from("<I", data, 5)[0]
    _reserved = data[9]
    msg_type, zip_length, length = struct.unpack_from("<HHH", data, 10)
    body = data[RESPONSE_HEADER_SIZE:]
    if zip_length != length:
        if len(body) < zip_length:
            raise FrameError(f"body truncated: {len(body)} < {zip_length}")
        body = body[:zip_length]
        # 解压输出上限 = 帧头 length 的 u16 宽度（≤65535）。decompress 用
        # max_length 增量截断，避免异常压缩体在「解完再比对长度」前撑爆内存
        # （fork eltdx 2efcb18 同款加固）。
        d = zlib.decompressobj()
        try:
            body = d.decompress(body, MAX_FRAME_UNZIPPED_BYTES + 1)
        except zlib.error as exc:
            raise FrameError(f"zlib decompress failed: {exc}") from exc
        if not d.eof:
            raise FrameError("compressed response ended before zlib stream EOF")
        if len(body) != length:
            raise FrameError(f"body length mismatch: {len(body)} != {length}")
    else:
        if len(body) < length:
            raise FrameError(f"body truncated: {len(body)} < {length}")
        body = body[:length]
    return Response(msg_id=msg_id, msg_type=msg_type, body=body, compressed=zip_length != length)
