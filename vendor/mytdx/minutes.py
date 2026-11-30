"""分时：今日 0x0537 / 历史 0x0FB4 / 近期 0x0FEB。"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

import struct

from .quotes import price_divisor
from .unit import read_varint

TYPE_TODAY_INTRADAY = 0x0537
TYPE_HISTORICAL_INTRADAY = 0x0FB4
TYPE_RECENT_INTRADAY = 0x0FEB

MARKET_ID = {"sz": 0, "sh": 1, "bj": 2}


def minute_index_label(index: int) -> str:
    total = 571 + index if index < 120 else index + 661
    return f"{(total // 60) % 24:02d}:{total % 60:02d}"


@dataclass
class MinutePoint:
    index: int
    time_label: str
    price_milli: int
    price: float
    volume: int
    price_field: int
    avg_field: int
    avg_price: float | None
    price_raw: int
    avg_raw: int
    record_hex: str = ""


@dataclass
class MinuteSeries:
    code: str
    trading_date: date | None
    points: list[MinutePoint] = field(default_factory=list)
    reserved_zero: int | None = None
    prev_close: float | None = None
    open_price: float | None = None


def _parse_relative_records(
    body: bytes,
    offset: int,
    count: int,
    divisor: int,
    with_date: date | None,
) -> list[MinutePoint]:
    points = []
    first_price: int | None = None
    first_avg: int | None = None
    for index in range(count):
        start = offset
        price_field, offset = read_varint(body, offset)
        avg_field, offset = read_varint(body, offset)
        volume, offset = read_varint(body, offset)
        if index == 0:
            first_price = price_field
            first_avg = avg_field
        price_raw = price_field if index == 0 else (first_price or 0) + price_field
        avg_raw = avg_field if index == 0 else (first_avg or 0) + avg_field
        price_milli = (price_raw * 10) // divisor
        points.append(
            MinutePoint(
                index=index,
                time_label=minute_index_label(index),
                price_milli=price_milli,
                price=price_milli / (1000.0),
                volume=volume,
                price_field=price_field,
                avg_field=avg_field,
                avg_price=avg_raw / (10000.0 * divisor),
                price_raw=price_raw,
                avg_raw=avg_raw,
                record_hex=body[start:offset].hex(),
            )
        )
    return points


def parse_today_intraday_payload(body: bytes, code: str) -> MinuteSeries:
    if len(body) < 4:
        raise ValueError("invalid today intraday payload")
    count = int.from_bytes(body[:2], "little")
    reserved_zero = int.from_bytes(body[2:4], "little")
    divisor = price_divisor(code)
    points = _parse_relative_records(body, 4, count, divisor, None)
    return MinuteSeries(code=code, trading_date=None, points=points, reserved_zero=reserved_zero)


def parse_recent_intraday_payload(
    body: bytes, code: str, trading_date: date
) -> MinuteSeries:
    if len(body) < 10:
        raise ValueError("invalid recent intraday payload")
    count = int.from_bytes(body[:2], "little")
    prev_close = struct.unpack("<f", body[2:6])[0]
    open_price = struct.unpack("<f", body[6:10])[0]
    divisor = price_divisor(code)
    points = _parse_relative_records(body, 10, count, divisor, trading_date)
    return MinuteSeries(
        code=code,
        trading_date=trading_date,
        points=points,
        prev_close=prev_close,
        open_price=open_price,
    )


def parse_historical_intraday_payload(
    body: bytes, code: str, trading_date: date
) -> MinuteSeries:
    if len(body) < 6:
        raise ValueError("invalid historical intraday payload")
    count = int.from_bytes(body[:2], "little")
    # 2..4 reserved u16, 4..6 may be f32 partial per upstream (prev close absent)
    divisor = price_divisor(code)
    points = _parse_relative_records(body, 6, count, divisor, trading_date)
    return MinuteSeries(code=code, trading_date=trading_date, points=points)


DEFAULT_TODAY_RESERVED_TAIL = b"\x00\x00\x00\x93"


def payload_today_intraday(code: str, reserved_tail: bytes = DEFAULT_TODAY_RESERVED_TAIL) -> bytes:
    if len(reserved_tail) != 4:
        raise ValueError("reserved_tail must be 4 bytes")
    return (
        MARKET_ID[code[:2]].to_bytes(2, "little")
        + code[2:].encode()
        + reserved_tail
    )


def payload_historical_intraday(code: str, trading_date_raw: int) -> bytes:
    return (
        trading_date_raw.to_bytes(4, "little")
        + bytes([MARKET_ID[code[:2]]])
        + code[2:].encode()
    )


def payload_recent_intraday(code: str, date_selector_raw: int) -> bytes:
    return (
        date_selector_raw.to_bytes(4, "little")
        + bytes([MARKET_ID[code[:2]]])
        + code[2:].encode()
    )
