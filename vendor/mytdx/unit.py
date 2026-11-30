"""varint / 价格链 / get_volume / K线时间解码（对应 eltdx unit.rs 规格）。"""

from __future__ import annotations

MAX_VARINT_BYTES = 10


def read_varint(data: bytes, offset: int) -> tuple[int, int]:
    if offset >= len(data):
        raise ValueError("varint unexpected EOF")
    magnitude = 0
    shift = 0
    count = 0
    pos = offset
    while True:
        if pos >= len(data):
            raise ValueError("varint unterminated")
        if count >= MAX_VARINT_BYTES:
            raise ValueError("varint too long")
        byte = data[pos]
        if count == 0:
            part = byte & 0x3F
        else:
            if shift >= 64:
                raise ValueError("varint overflow")
            part = (byte & 0x7F) << shift
        magnitude += part
        pos += 1
        count += 1
        if byte & 0x80 == 0:
            break
        shift = 6 if count == 1 else shift + 7
    if data[offset] & 0x40 == 0:
        value = magnitude
    elif magnitude == 1 << 63:
        value = -(1 << 63)
    else:
        value = -magnitude
    return value, pos


def get_volume(value: int) -> float:
    """成交量自定义浮点（wire value；*100 = 手数除以 multiple 后的口径由上层定）。"""
    if value == 0:
        return 0.0
    signed = value if value < 1 << 31 else value - (1 << 32)
    logpoint = signed >> 24
    hleax = (signed >> 16) & 0xFF
    lheax = (signed >> 8) & 0xFF
    lleax = signed & 0xFF
    base = 2.0 ** (logpoint * 2 - 0x7F)
    if hleax > 0x80:
        high = base * (64 + (hleax & 0x7F)) / 64.0
    else:
        high = base * hleax / 128.0
    scale = 2.0 if hleax & 0x80 else 1.0
    middle = base * lheax / 32768.0 * scale
    low = base * lleax / 8388608.0 * scale
    return base + high + middle + low


def decode_kline_datetime(raw: bytes, period_raw: int) -> tuple[int, int, int, int, int, int]:
    """4 字节时间字段。分钟线: date_packed/minute_of_day；日线等: yyyymmdd u32。

    日期非法时抛 ``ValueError``——**不要**静默返回越界的年月日，那会让
    记录边界判错（如指数/个股 K 线混淆）伪装成正常数据。
    """
    if len(raw) != 4:
        raise ValueError("kline time length")
    if period_raw in (0, 1, 2, 3, 7, 8):
        date_packed = int.from_bytes(raw[:2], "little")
        minute_of_day = int.from_bytes(raw[2:4], "little")
        year = (date_packed >> 11) + 2004
        month = (date_packed % 2048) // 100
        day = (date_packed % 2048) % 100
        return _validated(year, month, day, minute_of_day // 60, minute_of_day % 60, 0, raw)
    if period_raw == 13:
        import datetime

        epoch = datetime.datetime(2003, 12, 31)
        dt = epoch + datetime.timedelta(seconds=int.from_bytes(raw, "little"))
        return (dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second)
    date = int.from_bytes(raw, "little")
    year, rem = divmod(date, 10000)
    month, day = divmod(rem, 100)
    return _validated(year, month, day, 15, 0, 0, raw)


def _validated(
    year: int, month: int, day: int, hour: int, minute: int, second: int, raw: bytes
) -> tuple:
    """校验解出的日期时间在合理范围内，否则抛错并带上原始字节。"""
    if not (1990 <= year <= 2999):
        raise ValueError(f"invalid kline year {year} from raw {raw.hex(' ')}")
    if not (1 <= month <= 12):
        raise ValueError(f"invalid kline month {month} from raw {raw.hex(' ')}")
    if not (1 <= day <= 31):
        raise ValueError(f"invalid kline day {day} from raw {raw.hex(' ')}")
    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        raise ValueError(
            f"invalid kline time {hour}:{minute}:{second} from raw {raw.hex(' ')}"
        )
    return (year, month, day, hour, minute, second)
