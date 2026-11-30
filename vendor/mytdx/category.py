"""分类行情 0x054B 与旧版行情 0x053E。"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field

from .quotes import MARKET_ID, _floor_div, _milli_to_float
from .unit import read_varint

TYPE_CATEGORY_QUOTES = 0x054B
TYPE_LEGACY_QUOTES = 0x053E

QUOTE_LIST_PREFIX = b"\x05\x00\x00\x00\x00\x00\x00\x00"

CATEGORY_NAMES = {"沪深A股": 6, "A股": 6, "沪市A股": 6}

SORT_TYPES = {
    None: 0x0000,
    "代码": 0x0000,
    "现价": 0x0006,
    "成交量": 0x000A,
    "涨幅": 0x000E,
    "封单额": 0x001C,
    "开盘金额": 0x001D,
    "涨速": 0x002E,
    "短换手": 0x00CC,
    "量涨速": 0x00D0,
    "开盘抢筹": 0x010A,
    "2分钟金额": 0x010C,
    "开盘涨幅": 0x0119,
    "最高涨幅": 0x011A,
    "最低涨幅": 0x011B,
    "回撤": 0x011E,
    "攻击": 0x011F,
}


def payload_category_quotes(
    category: int,
    sort_type: int,
    start: int,
    count: int,
    sort_reverse: int,
    filter_raw: int = 0,
) -> bytes:
    values = (category, sort_type, start, count, sort_reverse, 5, filter_raw, 1, 0)
    return b"".join(v.to_bytes(2, "little") for v in values)


def payload_legacy_quotes(codes: list[str]) -> bytes:
    return QUOTE_LIST_PREFIX + len(codes).to_bytes(2, "little") + b"".join(
        bytes([MARKET_ID[c[:2]]]) + c[2:].encode() for c in codes
    )


@dataclass
class CategoryQuoteRecord:
    market_id: int
    code: str
    active1: int
    active2: int
    last_price: float
    pre_close_price: float
    open_price: float
    high_price: float
    low_price: float
    total_hand: int
    current_hand: int
    amount: float
    inside_dish: int
    outer_disc: int
    tail_raw: bytes = b""


@dataclass
class CategoryQuotePage:
    category: int
    sort_type: int
    start: int
    request_count: int
    records: list = field(default_factory=list)


def _parse_category_record(payload: bytes, offset: int) -> tuple[CategoryQuoteRecord, int]:
    start = offset
    if len(payload) < offset + 9:
        raise ValueError("truncated category quote record")
    market_id = payload[offset]
    code = payload[offset + 1 : offset + 7].decode("ascii")
    active1 = int.from_bytes(payload[offset + 7 : offset + 9], "little")
    offset += 9
    # 价格精度从记录自身 market_id+code 推导，不再依赖外部传参；若需强制指定可另行传入
    code_full = f"{_market_prefix(market_id)}{code}"
    divisor = _price_divisor_for(code_full)

    def price_of(raw: int) -> float:
        return _milli_to_float(_floor_div(raw * 10, divisor))

    close_raw, offset = read_varint(payload, offset)
    pre_close_diff, offset = read_varint(payload, offset)
    open_diff, offset = read_varint(payload, offset)
    high_diff, offset = read_varint(payload, offset)
    low_diff, offset = read_varint(payload, offset)
    server_time_raw, offset = read_varint(payload, offset)
    neg_price_raw, offset = read_varint(payload, offset)
    total_hand, offset = read_varint(payload, offset)
    current_hand, offset = read_varint(payload, offset)
    amount_raw = int.from_bytes(payload[offset : offset + 4], "little")
    offset += 4
    inside_dish, offset = read_varint(payload, offset)
    outer_disc, offset = read_varint(payload, offset)
    after_outer_raw, offset = read_varint(payload, offset)
    open_amount_raw, offset = read_varint(payload, offset)
    bid1_diff, offset = read_varint(payload, offset)
    ask1_diff, offset = read_varint(payload, offset)
    bid_vol1, offset = read_varint(payload, offset)
    ask_vol1, offset = read_varint(payload, offset)
    tail = payload[offset : offset + 56]
    offset += 56
    active2 = int.from_bytes(tail[54:56], "little")
    rec = CategoryQuoteRecord(
        market_id=market_id,
        code=code,
        active1=active1,
        active2=active2,
        last_price=price_of(close_raw),
        pre_close_price=price_of(close_raw + pre_close_diff),
        open_price=price_of(close_raw + open_diff),
        high_price=price_of(close_raw + high_diff),
        low_price=price_of(close_raw + low_diff),
        total_hand=total_hand,
        current_hand=current_hand,
        amount=amount_raw / 1000.0,
        inside_dish=inside_dish,
        outer_disc=outer_disc,
        tail_raw=tail,
    )
    return rec, offset


def _market_prefix(market_id: int) -> str:
    return {0: "sz", 1: "sh", 2: "bj"}.get(market_id, "sz")


def _price_divisor_for(code_full: str) -> int:
    from .quotes import price_divisor

    return price_divisor(code_full)


def parse_category_quotes_payload(
    body: bytes, category: int, sort_type: int, start: int, count: int, codes: list[str] | None = None
) -> CategoryQuotePage:
    if len(body) < 4:
        raise ValueError("invalid category quotes payload")
    header = int.from_bytes(body[:2], "little")
    n = int.from_bytes(body[2:4], "little")
    if n > (len(body) - 4) // 86:
        raise ValueError("truncated category quote record header")
    offset = 4
    records = []
    for i in range(n):
        rec, offset = _parse_category_record(body, offset)
        records.append(rec)
    return CategoryQuotePage(
        category=category, sort_type=sort_type, start=start, request_count=count, records=records
    )


def parse_legacy_quotes_payload(body: bytes, codes: list[str]) -> list[dict]:
    """旧版行情 0x053E：**marker 切分 + 完整记录解析**（2026-10-17 重写）。

    原简化实现只读「头部 + 5 个 varint」就当一条记录结束——真实记录在 low_diff
    之后还有 server_time/成交量/五档/交易状态等十几段，多码请求从第 2 条起全部
    错位（ASCII 解码崩 / 静默丢）。现按 eltdx 同款方案处理：

    1. 记录边界 = 下一记录的 7 字节 marker（market_id + 6 位代码）在 body 中的
       位置（最后一条到 EOF）；
    2. 记录内按序读：头(9) + close/pre/open/high/low 五 varint + server_time/
       unknown_after_time/total_hand/current_hand + amount(u32) + inside/outer/
       unknown_after_outer/open_amount_raw + 5×(bid_delta,ask_delta,bid_vol,
       ask_vol) + trading_status(u16) + 4 个尾部 varint + 可选 rise_speed(i16)/
       active2(u16)；
    3. 简化体（老夹具只到 low_diff）→ 尾部字段缺省 None，向后兼容。

    价格精度从记录自身的 ``market_id + code`` 推导（``0x044D`` 精度缓存），
    换算与 ``0x054B`` 一致：``milli = floor(raw * 10 / divisor)`` 再 ``/1000``。
    """
    if len(body) < 4:
        raise ValueError("invalid legacy quotes payload")
    count = int.from_bytes(body[2:4], "little")
    if count == 0:
        return []
    if len(codes) < count:
        raise ValueError(
            f"legacy quotes: 响应 {count} 条 > 请求 {len(codes)} 条，无法切分记录"
        )
    # marker 切分：record[i] 起点 = marker[i] 首次出现位置（record 0 恒为 4）
    starts = [4]
    search_from = 11  # 头 9 字节之后才可能出现下一 marker
    for i in range(1, count):
        code = codes[i]
        marker = bytes([MARKET_ID[code[:2]]]) + code[2:].encode()
        idx = body.find(marker, search_from)
        if idx == -1:
            raise ValueError(f"legacy quotes record marker not found: {code}")
        starts.append(idx)
        search_from = idx + 7

    out = []
    for i in range(count):
        rec_start = starts[i]
        rec_end = starts[i + 1] if i + 1 < count else len(body)
        offset = rec_start
        market_id = body[offset]
        code = body[offset + 1 : offset + 7].decode("ascii")
        active1 = int.from_bytes(body[offset + 7 : offset + 9], "little")
        offset += 9
        divisor = _price_divisor_for(f"{_market_prefix(market_id)}{code}")

        def price_of(raw: int, divisor: int = divisor) -> float:
            return _milli_to_float(_floor_div(raw * 10, divisor))

        close_raw, offset = read_varint(body, offset)
        pre_close_diff, offset = read_varint(body, offset)
        open_diff, offset = read_varint(body, offset)
        high_diff, offset = read_varint(body, offset)
        low_diff, offset = read_varint(body, offset)

        # —— 可选尾部（真实响应有；简化夹具体没有）——失败即按截断处理
        trading_status_raw = None
        total_hand = None
        amount_raw = None
        try:
            _server_time, offset = read_varint(body, offset)
            _unknown_after_time, offset = read_varint(body, offset)
            total_hand, offset = read_varint(body, offset)
            _current_hand, offset = read_varint(body, offset)
            amount_raw = int.from_bytes(body[offset : offset + 4], "little")
            offset += 4
            _inside, offset = read_varint(body, offset)
            _outer, offset = read_varint(body, offset)
            _unknown_after_outer, offset = read_varint(body, offset)
            _open_amount_raw, offset = read_varint(body, offset)
            for _ in range(5):
                _bid_delta, offset = read_varint(body, offset)
                _ask_delta, offset = read_varint(body, offset)
                _bid_vol, offset = read_varint(body, offset)
                _ask_vol, offset = read_varint(body, offset)
            trading_status_raw = int.from_bytes(body[offset : offset + 2], "little")
            offset += 2
            for _ in range(4):
                _tail, offset = read_varint(body, offset)
        except (ValueError, IndexError, struct.error):
            pass  # 简化体/截断体：尾部缺省

        out.append(
            {
                "market_id": market_id,
                "code": code,
                "active1": active1,
                "last_price": price_of(close_raw),
                "pre_close_price": price_of(close_raw + pre_close_diff),
                "open_price": price_of(close_raw + open_diff),
                "high_price": price_of(close_raw + high_diff),
                "low_price": price_of(close_raw + low_diff),
                "total_hand": total_hand,
                "amount_raw": amount_raw,
                "trading_status_raw": trading_status_raw,
                "record_hex": body[rec_start:offset].hex(),
            }
        )
    return out
