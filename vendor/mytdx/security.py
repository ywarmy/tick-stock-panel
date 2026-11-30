"""代码表 0x044D / 0x044E 与证券计数。"""

from __future__ import annotations

from dataclasses import dataclass

from .quotes import register_security_decimal

TYPE_SECURITY_LIST = 0x044D
TYPE_SECURITY_COUNT = 0x044E

MARKET_ID = {"sz": 0, "sh": 1, "bj": 2}


@dataclass
class SecurityCode:
    market_id: int
    code: str
    name: str
    multiple: int
    decimal: int
    previous_close_raw: bytes
    volume_ratio_base_raw: bytes

    @property
    def exchange(self) -> str:
        """``"sz"`` / ``"sh"`` / ``"bj"``。"""
        return _MARKET_NAMES.get(self.market_id, "")

    @property
    def full_code(self) -> str:
        """``"sz000001"`` 形式，可直接喂给其它方法。"""
        return f"{self.exchange}{self.code}"

    @property
    def category(self) -> str:
        """品种类别：``a_share`` / ``b_share`` / ``etf`` / ``index`` / ``bond`` …"""
        from .classify import classify_security

        return classify_security(self.exchange, self.code)[0]

    @property
    def category_reason(self) -> str:
        from .classify import classify_security

        return classify_security(self.exchange, self.code)[1]

    @property
    def board(self) -> str:
        """板块归属：``sse_main_board`` / ``szse_chinext`` / …（非 A 股为 ``none``）"""
        from .classify import classify_board

        return classify_board(self.exchange, self.code, self.category)

    @property
    def previous_close(self) -> float | None:
        """前收盘价（按 ``decimal`` 换算）。``multiple == 0`` 时返回 ``None``。"""
        if not self.multiple or len(self.previous_close_raw) < 4:
            return None
        raw = int.from_bytes(self.previous_close_raw[:4], "little")
        return round(raw / self.multiple, max(self.decimal, 2))


_MARKET_NAMES = {0: "sz", 1: "sh", 2: "bj"}


def payload_security_list(market: str, start: int, limit: int) -> bytes:
    return (
        MARKET_ID[market].to_bytes(2, "little")
        + start.to_bytes(4, "little")
        + limit.to_bytes(2, "little")
        + (0).to_bytes(6, "little")  # reserved tail
    )


def payload_security_count(market: str, client_date_yyyymmdd: int) -> bytes:
    return MARKET_ID[market].to_bytes(2, "little") + client_date_yyyymmdd.to_bytes(
        4, "little"
    )


def parse_security_count(body: bytes) -> int:
    if len(body) < 2:
        raise ValueError("invalid security count payload")
    return int.from_bytes(body[:2], "little")


CODE_RECORD_SIZE = 37


def _decode_gbk(data: bytes) -> str:
    out = data.decode("gbk", errors="replace")
    return out.replace("\x00", "").rstrip()


def parse_security_list_payload(body: bytes, market: str = "sz") -> list[SecurityCode]:
    if len(body) < 2:
        raise ValueError("invalid security list payload")
    count = int.from_bytes(body[:2], "little")
    expected = 2 + count * CODE_RECORD_SIZE
    if len(body) < expected:
        raise ValueError("truncated security list payload")
    items: list[SecurityCode] = []
    for i in range(count):
        rec = body[2 + i * CODE_RECORD_SIZE : 2 + (i + 1) * CODE_RECORD_SIZE]
        code = rec[:6].decode("ascii")
        multiple = int.from_bytes(rec[6:8], "little")
        name = _decode_gbk(rec[8:24])
        unknown0_raw = rec[24:28]
        decimal = rec[28]
        previous_close_raw = rec[29:33]
        unknown3_raw = rec[33:37]
        register_security_decimal(f"{market}{code}", decimal)
        items.append(
            SecurityCode(
                market_id=MARKET_ID[market],
                code=code,
                name=name,
                multiple=multiple,
                decimal=decimal,
                previous_close_raw=previous_close_raw,
                volume_ratio_base_raw=unknown0_raw,
            )
        )
    return items
