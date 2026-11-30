"""Tier 4：五档推送 0x0547（XOR 0x93）与资金流 0x0FFC（特殊 msg_id）。"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field

from .quotes import (
    QuoteLevel,
    decode_k,
    price_divisor,
    _floor_div,
    _milli_to_float,
)
from .unit import get_volume, read_varint

TYPE_REFRESH_STREAM = 0x0547

#: 0x0547 五档刷新单次请求代码数上限（eltdx 文档标注，超限服务端静默截断）。
MAX_DEPTH_CODES = 100
TYPE_MONEY_FLOW = 0x0FFC

MARKET_ID = {"sz": 0, "sh": 1, "bj": 2}

MONEY_FLOW_CHANNEL = 0x2D
MONEY_FLOW_ROUTE = 0x7E
MONEY_FLOW_SIZE = 38
MONEY_FLOW_HEADER_SIZE = 0x28
MONEY_FLOW_RECORD_SIZE = 0x58


# ---------------- 五档推送 ----------------


def payload_refresh_stream(items: list[tuple[str, int]]) -> bytes:
    """items: [(code, cursor), ...]；cursor 首次 0。"""
    data = len(items).to_bytes(2, "little")
    for code, cursor in items:
        data += bytes([MARKET_ID[code[:2]]]) + code[2:].encode() + cursor.to_bytes(
            4, "little"
        )
    return data


def _xor93(data: bytes) -> bytes:
    return bytes(b ^ 0x93 for b in data)


@dataclass
class QuoteRefreshRecord:
    market_id: int
    code: str
    active: int
    update_time_raw: int
    last_price: float
    last_close_price: float
    open_price: float
    high_price: float
    low_price: float
    total_hand: int
    current_hand: int
    amount: float
    amount_raw: int
    inside_dish: int
    outer_disc: int
    open_amount_raw: int
    open_amount_yuan: float
    buy_levels: list = field(default_factory=list)
    sell_levels: list = field(default_factory=list)
    tail_raw: bytes = b""


def _parse_refresh_record(record: bytes, code_full: str) -> QuoteRefreshRecord:
    if len(record) < 9:
        raise ValueError("truncated refresh record")
    market_id = record[0]
    code = record[1:7].decode("ascii")
    active = int.from_bytes(record[7:9], "little")
    prices, offset = decode_k(record, 9)
    update_time_raw = int.from_bytes(record[offset : offset + 4], "little")
    offset += 4
    status_or_reserved_raw, offset = read_varint(record, offset)
    total_hand, offset = read_varint(record, offset)
    current_hand, offset = read_varint(record, offset)
    amount_raw = int.from_bytes(record[offset : offset + 4], "little")
    offset += 4
    inside_dish, offset = read_varint(record, offset)
    outer_disc, offset = read_varint(record, offset)
    unknown_after_outer_raw, offset = read_varint(record, offset)
    open_amount_raw, offset = read_varint(record, offset)
    divisor = price_divisor(code_full)
    buy_levels, sell_levels = [], []
    for _ in range(5):
        buy_delta, offset = read_varint(record, offset)
        sell_delta, offset = read_varint(record, offset)
        buy_volume, offset = read_varint(record, offset)
        sell_volume, offset = read_varint(record, offset)
        buy_levels.append(
            QuoteLevel(
                _milli_to_float(
                    _floor_div(prices.current_milli + buy_delta * 10, divisor)
                ),
                buy_volume,
                buy_delta,
            )
        )
        sell_levels.append(
            QuoteLevel(
                _milli_to_float(
                    _floor_div(prices.current_milli + sell_delta * 10, divisor)
                ),
                sell_volume,
                sell_delta,
            )
        )
    return QuoteRefreshRecord(
        market_id=market_id,
        code=code,
        active=active,
        update_time_raw=update_time_raw,
        last_price=_milli_to_float(_floor_div(prices.current_milli, divisor)),
        last_close_price=_milli_to_float(_floor_div(prices.last_close_milli, divisor)),
        open_price=_milli_to_float(_floor_div(prices.open_milli, divisor)),
        high_price=_milli_to_float(_floor_div(prices.high_milli, divisor)),
        low_price=_milli_to_float(_floor_div(prices.low_milli, divisor)),
        total_hand=total_hand,
        current_hand=current_hand,
        amount=get_volume(amount_raw),
        amount_raw=amount_raw,
        inside_dish=inside_dish,
        outer_disc=outer_disc,
        open_amount_raw=open_amount_raw,
        open_amount_yuan=float(open_amount_raw * 10),
        buy_levels=buy_levels,
        sell_levels=sell_levels,
        tail_raw=record[offset:],
    )


def _split_records(data: bytes, codes: list[str]) -> list[bytes]:
    if len(codes) <= 1:
        return [data] if data else []
    starts = [0]
    search_from = 7
    markers = [bytes([MARKET_ID[c[:2]]]) + c[2:].encode() for c in codes]
    while len(starts) < len(codes):
        found = None
        for marker in markers:
            pos = data.find(marker, search_from)
            if pos >= 0 and (found is None or pos < found):
                found = pos
        if found is None:
            break
        starts.append(found)
        search_from = found + 7
    bounds = starts + [len(data)]
    return [data[bounds[i] : bounds[i + 1]] for i in range(len(starts))]


def parse_refresh_stream_payload(
    body: bytes, codes: list[str]
) -> list[QuoteRefreshRecord]:
    decoded = _xor93(body)
    if len(decoded) < 2:
        raise ValueError("invalid refresh stream payload")
    count = int.from_bytes(decoded[:2], "little")
    if count == 0:
        return []
    if count > len(codes):
        raise ValueError("refresh response count exceeds request codes")
    records = _split_records(decoded[2:], codes[:count])
    return [_parse_refresh_record(rec, codes[i]) for i, rec in enumerate(records)]


# ---------------- 资金流 ----------------


def payload_money_flow(code: str) -> bytes:
    data = bytes([MARKET_ID[code[:2]], 0]) + code[2:].encode()
    return data.ljust(MONEY_FLOW_SIZE, b"\x00")


def money_flow_wire_msg_id(seq: int) -> int:
    return (seq & 0xFF) | (MONEY_FLOW_CHANNEL << 8) | (MONEY_FLOW_ROUTE << 16)


@dataclass
class MoneyFlowRecord:
    date_raw: int
    raw: list
    total_amount: float
    buckets: list
    main_net: float
    main_ratio: float
    main_buy_net: float
    main_buy_ratio: float

    @property
    def main_ratio_frac(self) -> float:
        """主力净额占总成交额的**比例**（``0.01`` = 1%）。

        ``main_ratio`` 是**百分数**（``-2.402`` 表示 -2.402%），
        直接用 ``:.2%`` 格式化会放大 100 倍。要比例就用本属性。

        实测校验：``main_net / total_amount == main_ratio / 100``。
        """
        return self.main_ratio / 100.0

    @property
    def main_buy_ratio_frac(self) -> float:
        """主力买入净额占总成交额的比例（``0.01`` = 1%）。"""
        return self.main_buy_ratio / 100.0


def _parse_money_flow_record(record: bytes) -> MoneyFlowRecord:
    date_raw = int.from_bytes(record[:4], "little")
    raw = [
        int.from_bytes(record[4 + i * 4 : 8 + i * 4], "little") for i in range(21)
    ]
    total_amount = struct.unpack("<f", record[8:12])[0]
    buckets: list[int] = [0] * 16
    for i in range(8):
        packed = raw[10 + i]
        buckets[i * 2] = packed & 0xFFFF
        buckets[i * 2 + 1] = packed >> 16
    bucket = (
        buckets[0] - buckets[1] + buckets[4] - buckets[5]
    )
    main_buy_bucket = (
        buckets[2] - buckets[3] + buckets[6] - buckets[7]
        + buckets[10] - buckets[11] + buckets[14] - buckets[15]
    )
    return MoneyFlowRecord(
        date_raw=date_raw,
        raw=raw,
        total_amount=total_amount,
        buckets=buckets,
        main_net=bucket / 50000.0 * total_amount,
        main_ratio=bucket / 500.0,
        main_buy_net=main_buy_bucket / 50000.0 * total_amount,
        main_buy_ratio=main_buy_bucket / 500.0,
    )


def parse_money_flow_payload(body: bytes) -> list:
    """返回 [(market_id, code, records), ...] 块列表。"""
    if len(body) < MONEY_FLOW_HEADER_SIZE:
        raise ValueError("payload is shorter than the instrument header")
    blocks = []
    offset = 0
    while offset < len(body):
        if len(body) - offset < MONEY_FLOW_HEADER_SIZE:
            raise ValueError("truncated instrument header")
        header = body[offset : offset + MONEY_FLOW_HEADER_SIZE]
        header_end = offset + MONEY_FLOW_HEADER_SIZE
        market_id = header[0]
        code = header[2:8].decode("ascii")
        reported = int.from_bytes(header[0x26:0x28], "little")
        available = (len(body) - header_end) // MONEY_FLOW_RECORD_SIZE
        count = available if reported == 0 else reported
        records_end = header_end + count * MONEY_FLOW_RECORD_SIZE
        if records_end > len(body):
            raise ValueError("truncated money-flow records")
        records = [
            _parse_money_flow_record(
                body[header_end + i * MONEY_FLOW_RECORD_SIZE : header_end + (i + 1) * MONEY_FLOW_RECORD_SIZE]
            )
            for i in range(count)
        ]
        blocks.append((market_id, code, records))
        offset = records_end
    return blocks
