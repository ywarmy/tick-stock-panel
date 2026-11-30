"""退市K线 0x052B / 分时副图 0x051B / 走势图 0x0FD1 解析器。"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field

from .unit import read_varint


# ---- 退市K线 0x052B（17B 记录：date u32 + 4 varint 价格链 + volume varint + amount u32 + 4B 尾）----


@dataclass
class DelistedBar:
    date_raw: int
    open: float
    close: float
    high: float
    low: float
    volume_raw: int
    amount_raw: int


def parse_delisted_klines_payload(body: bytes) -> list[DelistedBar]:
    if len(body) < 2:
        raise ValueError("invalid payload")
    count = int.from_bytes(body[:2], "little")
    if count > (len(body) - 2) // 17:
        raise ValueError("truncated kline record")
    offset = 2
    bars: list[DelistedBar] = []
    last_close_milli = 0
    for _ in range(count):
        date_raw = int.from_bytes(body[offset : offset + 4], "little")
        offset += 4
        open_delta, offset = read_varint(body, offset)
        close_delta, offset = read_varint(body, offset)
        high_delta, offset = read_varint(body, offset)
        low_delta, offset = read_varint(body, offset)
        open_milli = last_close_milli + open_delta
        close_milli = open_milli + close_delta
        high_milli = open_milli + high_delta
        low_milli = open_milli + low_delta
        if low_milli > min(open_milli, close_milli) or high_milli < max(open_milli, close_milli):
            raise ValueError("invalid OHLC")
        volume_shares, offset = read_varint(body, offset)
        amount_raw = int.from_bytes(body[offset : offset + 4], "little")
        offset += 4
        offset += 4  # unknown suffix
        last_close_milli = close_milli
        bars.append(
            DelistedBar(
                date_raw=date_raw,
                open=open_milli / 1000,
                close=close_milli / 1000,
                high=high_milli / 1000,
                low=low_milli / 1000,
                volume_raw=volume_shares,
                amount_raw=amount_raw,
            )
        )
    return bars


# ---- 分时副图 0x051B ----


@dataclass
class MinuteAuxPoint:
    index: int
    time_label: str
    series_a: float
    series_b: float


def minute_index_label(index: int) -> str:
    total = 571 + index if index < 120 else index + 661
    return f"{(total // 60) % 24:02d}:{total % 60:02d}"


def parse_intraday_aux_payload(body: bytes, kind: int = 0) -> list:
    """kind=0x0B 成交对比：N×(f32 prev, f32 cur)；其他：N×(varint a, varint b)。"""
    if len(body) < 2:
        raise ValueError("invalid intraday aux payload")
    count = int.from_bytes(body[:2], "little")
    offset = 2
    points: list = []
    if kind == 0x0B:
        if count * 8 + 2 != len(body):
            raise ValueError("invalid intraday volume comparison length")
        for index in range(count):
            prev = struct.unpack_from("<f", body, offset)[0]
            offset += 4
            cur = struct.unpack_from("<f", body, offset)[0]
            offset += 4
            points.append(
                MinuteAuxPoint(index, minute_index_label(index), prev, cur)
            )
    else:
        for index in range(count):
            a, offset = read_varint(body, offset)
            b, offset = read_varint(body, offset)
            points.append(MinuteAuxPoint(index, minute_index_label(index), a, b))
    return points


# ---- 走势图 0x0FD1（42B 头 + N×f32）----


@dataclass
class SparklineSeries:
    code: str
    selector: int
    base_price: float
    prices: list = field(default_factory=list)


def parse_sparkline_payload(body: bytes) -> SparklineSeries:
    if len(body) < 42:
        raise ValueError("invalid sparkline payload")
    code = body[2:8].decode("ascii", errors="replace")
    selector = body[24]
    base_price = struct.unpack_from("<f", body, 36)[0]
    price_count = int.from_bytes(body[40:42], "little")
    expected = 42 + price_count * 4
    if len(body) != expected:
        raise ValueError(f"invalid sparkline length: {len(body)} != {expected}")
    prices = [struct.unpack_from("<f", body, 42 + i * 4)[0] for i in range(price_count)]
    return SparklineSeries(code=code, selector=selector, base_price=base_price, prices=prices)
