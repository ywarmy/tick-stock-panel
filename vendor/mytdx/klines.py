"""K线请求与响应解析（0x052D）。

请求 payload 42 字节:
  market u16 + code(6) + period_raw u16 + period_param u16
  + start u16 + count u16 + adjust u16 + anchor_date_raw u32 + zeros(20)

响应: count u16 + N×(time4 + open/close/high/low varint + volume u32 + amount u32)
  **指数**每条记录额外多 4 字节（up u16 + down u16，上涨/下跌家数）。
价格链: close = open + close_delta; high/low 相对 open；open 相对前一根 close。

顺序与翻页:
  页内**升序**（最早 → 最新），`bars[-1]` 是最新一根。
  `start=0, count=N` 取最近 N 根；`start=N` 从最新往前跳过 N 根再取 count 根。
  服务端超上限会截断但不报错 —— 翻页结束条件必须用 `len(bars) < count`。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .exceptions import ProtocolError
from .unit import decode_kline_datetime, get_volume, read_varint

TYPE_KLINES = 0x052D

PERIOD_RAW = {
    "5m": 0,
    "15m": 1,
    "30m": 2,
    "60m": 3,
    "day": 4,
    "week": 5,
    "month": 6,
    "1m": 7,
    "quarter": 10,
    "year": 11,
}
# 所有命名周期 parameter 均为 1；扩展周期用 raw 8/9/13
PERIOD_PARAM = 1

MARKET_ID = {"sz": 0, "sh": 1, "bj": 2}

#: 服务端单次请求的 K 线根数上限（实测所有周期/市场一致）。
#: 超过它服务端**不报错**，而是返回「count=800 但 0 条记录」的畸形响应——
#: 所以必须在客户端拦住，并引导用户改用 ``get_all_klines`` 自动翻页。
MAX_KLINE_COUNT = 800

#: 指数每条记录比个股多的字节数（上涨家数 u16 + 下跌家数 u16）
INDEX_EXTRA_BYTES = 4

# 指数代码前缀（按市场区分——sz000001 是平安银行，sh000001 才是上证指数）
# ⚠️ sh880/881 是**通达信本地板块指数**（880xxx 板块/881xxx 细分），服务端同样按
#    指数记录布局返回（每条比个股多 4 字节涨跌家数）——按个股解会从第 2 根起全部错位。
#    与 classify.py 的指数前缀表保持一致。
_INDEX_PREFIXES = {
    "sh": ("000", "880", "881", "950", "999"),   # 上证指数/板块指数/中证指数
    "sz": ("399",),         # 深证成指/创业板指
    "bj": ("899",),         # 北证50
}


def is_index_code(code: str) -> bool:
    """按 ``市场 + 代码`` 推断是否指数。"""
    if len(code) < 3:
        return False
    market, number = code[:2].lower(), code[2:]
    return number.startswith(_INDEX_PREFIXES.get(market, ()))


@dataclass
class KlineBar:
    time: tuple
    open: float
    close: float
    high: float
    low: float
    volume_wire: float
    volume_raw: int
    amount_raw: int
    #: 仅指数 K 线有值：该周期内上涨/下跌家数
    up_count: int | None = None
    down_count: int | None = None

    @property
    def is_index_bar(self) -> bool:
        return self.up_count is not None


@dataclass
class KlinesRequest:
    code: str
    period: str = "day"
    start: int = 0
    count: int = 420
    adjust: int = 0
    anchor_date_raw: int = 0
    #: ``"auto"`` 按代码推断 / ``"stock"`` / ``"index"``。
    #: 指数 K 线每条记录多 4 字节，判错会让整段日期漂移——所以必须明确。
    kind: str = "auto"

    @property
    def market(self) -> str:
        return self.code[:2]

    @property
    def number(self) -> str:
        return self.code[2:]

    @property
    def is_index(self) -> bool:
        if self.kind == "index":
            return True
        if self.kind == "stock":
            return False
        return is_index_code(self.code)

    def payload(self) -> bytes:
        if not 1 <= self.count <= MAX_KLINE_COUNT:
            raise ValueError(
                f"kline count must be between 1 and {MAX_KLINE_COUNT}, got {self.count}; "
                f"the server returns a malformed response (declared count but no records) "
                f"above this limit — use QuoteClient.get_all_klines() to page automatically"
            )
        if not 0 <= self.start <= 0xFFFF:
            raise ValueError(f"kline start must be between 0 and 65535, got {self.start}")
        raw = PERIOD_RAW[self.period]
        param = PERIOD_PARAM
        return (
            MARKET_ID[self.market].to_bytes(2, "little")
            + self.number.encode("ascii")
            + raw.to_bytes(2, "little")
            + param.to_bytes(2, "little")
            + self.start.to_bytes(2, "little")
            + self.count.to_bytes(2, "little")
            + self.adjust.to_bytes(2, "little")
            + self.anchor_date_raw.to_bytes(4, "little")
            + b"\x00" * 20
        )


@dataclass
class KlineSeries:
    request: KlinesRequest
    bars: list[KlineBar] = field(default_factory=list)

    @property
    def is_index(self) -> bool:
        return self.request.is_index


def parse_klines_payload(body: bytes, request: KlinesRequest) -> KlineSeries:
    """解析 0x052D 响应。

    指数记录比个股多 4 字节（上涨/下跌家数）。少跳这 4 字节会让**从第 2 根起
    所有日期与价格全部错位**——因此本函数在结束时校验字节消耗是否恰好等于
    body 长度，一旦漂移立即抛 ``ProtocolError`` 而不是返回垃圾数据。
    """
    if len(body) < 2:
        raise ValueError("invalid klines payload")
    count = int.from_bytes(body[:2], "little")
    period_raw = PERIOD_RAW[request.period]
    index_mode = request.is_index

    # 每条记录最小字节数：time(4) + 4 个 varint(≥1B) + volume(4) + amount(4) [+4]
    minimum_record = 16 + (INDEX_EXTRA_BYTES if index_mode else 0)
    if count > max(len(body) - 2, 0) // minimum_record:
        raise ProtocolError(
            f"klines payload truncated: count={count} needs at least "
            f"{count * minimum_record + 2}B, got {len(body)}B "
            f"(kind={'index' if index_mode else 'stock'})"
        )

    offset = 2
    bars: list[KlineBar] = []
    last_close = 0
    for _ in range(count):
        time = decode_kline_datetime(body[offset : offset + 4], period_raw)
        offset += 4
        open_delta, offset = read_varint(body, offset)
        close_delta, offset = read_varint(body, offset)
        high_delta, offset = read_varint(body, offset)
        low_delta, offset = read_varint(body, offset)
        if bars:
            open_wire = last_close + open_delta
        else:
            open_wire = open_delta
        close_wire = open_wire + close_delta
        high_wire = open_wire + high_delta
        low_wire = open_wire + low_delta
        last_close = close_wire
        volume_raw = int.from_bytes(body[offset : offset + 4], "little")
        offset += 4
        amount_raw = int.from_bytes(body[offset : offset + 4], "little")
        offset += 4
        up_count = down_count = None
        if index_mode:
            up_count = int.from_bytes(body[offset : offset + 2], "little")
            down_count = int.from_bytes(body[offset + 2 : offset + 4], "little")
            offset += INDEX_EXTRA_BYTES
        bars.append(
            KlineBar(
                time=time,
                open=open_wire / 1000,
                close=close_wire / 1000,
                high=high_wire / 1000,
                low=low_wire / 1000,
                volume_wire=get_volume(volume_raw),
                volume_raw=volume_raw,
                amount_raw=amount_raw,
                up_count=up_count,
                down_count=down_count,
            )
        )

    if offset != len(body):
        # 字节没吃干净 = 记录边界判错（最常见是 index/stock 判反）。
        # 静默返回会让用户拿到漂移后的假日期，必须报错。
        raise ProtocolError(
            f"klines payload has {len(body) - offset} trailing bytes after "
            f"{count} records (kind={'index' if index_mode else 'stock'}); "
            f"record boundary mismatch — try kind='index' or kind='stock' explicitly"
        )
    return KlineSeries(request=request, bars=bars)
