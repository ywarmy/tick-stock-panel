"""特殊限制 0x0452（ST 涨跌幅等）。"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field
from typing import Any

TYPE_SPECIAL_LIMITS = 0x0452
LIMIT_RECORD_SIZE = 13


def payload_special_limits(start_index: int) -> bytes:
    return start_index.to_bytes(2, "little") + b"\x00" * 12


@dataclass
class SpecialLimitRecord:
    market_id: int
    code: str
    upper_price: float
    lower_price: float
    upper_price_raw: bytes
    lower_price_raw: bytes


@dataclass
class SpecialLimitPage:
    start_index: int
    records: list[SpecialLimitRecord] = field(default_factory=list)


#: scan_special 全量扫描的行数上限（eltdx 对齐：防误传大值无限制翻页）。
MAX_SCAN_SPECIAL_ROWS = 10000


def scan_special(client: Any, *, max_rows: int = MAX_SCAN_SPECIAL_ROWS) -> list[SpecialLimitRecord]:
    """0x0452 自动翻页，扫完全部特殊限制记录。

    :param max_rows: 最多扫描的行数，默认/上限 10000（防无限制翻页）。
    :raises ValueError: ``max_rows`` 不在 1..10000。
    """
    if not 1 <= max_rows <= MAX_SCAN_SPECIAL_ROWS:
        raise ValueError(
            f"scan_special max_rows must be in 1..{MAX_SCAN_SPECIAL_ROWS}, got {max_rows}"
        )
    records: list[SpecialLimitRecord] = []
    start = 0
    while len(records) < max_rows:
        page = client.get_special_limits(start)
        if not page.records:
            break
        records.extend(page.records)
        start += len(page.records)
        if len(page.records) < 100:  # 未满页，视为最后一页
            break
    return records[:max_rows]


def parse_special_limits_payload(body: bytes, start_index: int = 0) -> SpecialLimitPage:
    if len(body) < 2:
        raise ValueError("invalid special limits payload")
    count = int.from_bytes(body[:2], "little")
    expected = 2 + count * LIMIT_RECORD_SIZE
    if len(body) != expected:
        raise ValueError(f"invalid special limits length: {len(body)} != {expected}")
    records = []
    for i in range(count):
        rec = body[2 + i * LIMIT_RECORD_SIZE : 2 + (i + 1) * LIMIT_RECORD_SIZE]
        records.append(
            SpecialLimitRecord(
                market_id=rec[0],
                code=f"{int.from_bytes(rec[1:5], 'little'):06d}",
                upper_price=struct.unpack("<f", rec[5:9])[0],
                lower_price=struct.unpack("<f", rec[9:13])[0],
                upper_price_raw=rec[5:9],
                lower_price_raw=rec[9:13],
            )
        )
    return SpecialLimitPage(start_index=start_index, records=records)
