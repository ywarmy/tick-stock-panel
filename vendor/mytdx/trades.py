"""逐笔成交：今日 0x0FC5 / 历史 0x0FC6。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

import struct

from .unit import read_varint

TYPE_TODAY_TICKS = 0x0FC5
TYPE_HISTORICAL_TICKS = 0x0FC6

MARKET_ID = {"sz": 0, "sh": 1, "bj": 2}

SIDE_NAMES = {0: "buy", 1: "sell", 2: "neutral"}


def _side(status_raw: int) -> str:
    return SIDE_NAMES.get(status_raw, f"status_{status_raw}")


@dataclass
class TradeTick:
    index: int
    absolute_index: int
    time_minutes: int
    time_label: str
    price: float
    price_milli: int
    volume: int
    order_count: int
    status_raw: int
    side: str
    price_delta_raw: int
    price_acc_raw: int
    unknown_tail_raw: int | None
    reserved_zero: int | None
    record_hex: str = ""


@dataclass
class TradePage:
    code: str
    start: int
    request_count: int
    ticks: list[TradeTick] = field(default_factory=list)
    price_base_raw_f32: float | None = None
    trading_date: date | None = None


def _time_label(minutes: int, with_seconds: int | None = None) -> str:
    h, m = divmod(minutes, 60)
    if with_seconds is None:
        return f"{h:02d}:{m:02d}"
    return f"{h:02d}:{m:02d}:{with_seconds:02d}"


def _parse_tick_records(
    body: bytes,
    offset: int,
    record_count: int,
    start: int,
    tail_kind: str,
) -> list[TradeTick]:
    price_acc_raw = 0
    ticks: list[TradeTick] = []
    for index in range(record_count):
        rec_start = offset
        time_minutes = int.from_bytes(body[offset : offset + 2], "little")
        offset += 2
        price_delta_raw, offset = read_varint(body, offset)
        volume, offset = read_varint(body, offset)
        order_count, offset = read_varint(body, offset)
        status_raw, offset = read_varint(body, offset)
        tail_value, offset = read_varint(body, offset)
        price_acc_raw += price_delta_raw
        price = price_acc_raw / 100.0
        price_milli = round(price * 1000)
        ticks.append(
            TradeTick(
                index=index,
                absolute_index=start + index,
                time_minutes=time_minutes,
                time_label=_time_label(time_minutes),
                price=price,
                price_milli=price_milli,
                volume=volume,
                order_count=order_count,
                status_raw=status_raw,
                side=_side(status_raw),
                price_delta_raw=price_delta_raw,
                price_acc_raw=price_acc_raw,
                unknown_tail_raw=tail_value if tail_kind == "unknown" else None,
                reserved_zero=tail_value if tail_kind == "reserved" else None,
                record_hex=body[rec_start:offset].hex(),
            )
        )
    return ticks


def parse_today_ticks_payload(body: bytes, code: str, start: int, count: int) -> TradePage:
    if len(body) < 2:
        raise ValueError("invalid today ticks payload")
    record_count = int.from_bytes(body[:2], "little")
    ticks = _parse_tick_records(body, 2, record_count, start, "unknown")
    return TradePage(code=code, start=start, request_count=count, ticks=ticks)


def parse_historical_ticks_payload(
    body: bytes, code: str, start: int, count: int, trading_date: date
) -> TradePage:
    if len(body) < 6:
        raise ValueError("invalid historical ticks payload")
    record_count = int.from_bytes(body[:2], "little")
    price_base_raw_f32 = struct.unpack("<f", body[2:6])[0]
    ticks = _parse_tick_records(body, 6, record_count, start, "reserved")
    return TradePage(
        code=code,
        start=start,
        request_count=count,
        ticks=ticks,
        price_base_raw_f32=price_base_raw_f32,
        trading_date=trading_date,
    )


def payload_today_ticks(code: str, start: int, count: int) -> bytes:
    return (
        bytes([MARKET_ID[code[:2]], 0])
        + code[2:].encode()
        + start.to_bytes(2, "little")
        + count.to_bytes(2, "little")
    )


def payload_historical_ticks(
    code: str, trading_date_raw: int, start: int, count: int
) -> bytes:
    return (
        trading_date_raw.to_bytes(4, "little")
        + MARKET_ID[code[:2]].to_bytes(2, "little")
        + code[2:].encode()
        + start.to_bytes(2, "little")
        + count.to_bytes(2, "little")
    )
