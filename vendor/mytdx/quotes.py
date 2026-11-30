"""快照 0x054C 解析（含 decode_k 价格五元组、记录切分）。"""

from __future__ import annotations

from dataclasses import dataclass, field

from .unit import get_volume, read_varint

TYPE_SNAPSHOTS = 0x054C

ETF_PREFIXES = ("15", "16", "50", "51", "52", "53", "56", "58")

MARKET_ID = {"sz": 0, "sh": 1, "bj": 2}

#: 0x054C 单次请求代码数上限。服务端对超限请求**静默截断**（实测请求 96/81
#: 均只返回 80 条、无任何报错），必须客户端前置拦截。
MAX_SNAPSHOT_COUNT = 80

QUOTE_LIST_PREFIX = b"\x05\x00\x00\x00\x00\x00\x00\x00"

# 运行时精度缓存（0x044D 注册）
_security_decimals: dict[str, int] = {}


def _normalize_code(code: str) -> str:
    """把 ``sz000001`` / ``000001`` / ``SZ000001`` 统一成 ``000001``。"""
    text = code.strip().lower()
    if len(text) == 8 and text[:2].isalpha():
        text = text[2:]
    return text


def register_security_decimal(code: str, decimal: int) -> None:
    """注册标的的价格精度（``0x044D`` 解析时自动调用）。

    键统一成 6 位数字——``price_divisor`` 是按 6 位码查的，若此处存
    ``"sz000001"`` 而查询用 ``"000001"``，缓存将**永不命中**（历史 bug）。
    """
    _security_decimals[_normalize_code(code)] = decimal


def security_decimal(code: str) -> int | None:
    """查已注册的价格精度；未注册返回 ``None``（调用方需有回退策略）。"""
    return _security_decimals.get(_normalize_code(code))


def price_divisor(code: str) -> int:
    """返回毫值 → 实际价格的除数。

    已注册精度时按精度算：≤2 位小数用 1，否则用 ``10 ** (d - 2)``；
    未注册时回退到 ETF 前缀启发式（ETF 多为 3 位小数）。
    """
    number = _normalize_code(code)
    d = security_decimal(number)
    if d is not None:
        return 1 if d <= 2 else 10 ** (d - 2)
    return 10 if number.startswith(ETF_PREFIXES) else 1


def _floor_div(value: int, divisor: int) -> int:
    q, r = divmod(value, divisor)
    return q - 1 if r < 0 else q


def _milli_to_float(milli: int) -> float:
    return milli / 1000.0


@dataclass
class KPriceValues:
    current_milli: int
    last_close_milli: int
    open_milli: int
    high_milli: int
    low_milli: int


def decode_k(data: bytes, offset: int) -> tuple[KPriceValues, int]:
    """五元组链式价格（wire 单位 0.01 厘 → milli ×10 由调用方处理）。

    current = delta_current
    last_close = current + delta_last_close
    open = current + delta_open; high/low 相对 current。
    wire 值 ×10 转毫。"""
    current_delta, offset = read_varint(data, offset)
    last_close_delta, offset = read_varint(data, offset)
    open_delta, offset = read_varint(data, offset)
    high_delta, offset = read_varint(data, offset)
    low_delta, offset = read_varint(data, offset)
    current_milli = current_delta * 10
    return (
        KPriceValues(
            current_milli=current_milli,
            last_close_milli=(current_delta + last_close_delta) * 10,
            open_milli=(current_delta + open_delta) * 10,
            high_milli=(current_delta + high_delta) * 10,
            low_milli=(current_delta + low_delta) * 10,
        ),
        offset,
    )


@dataclass
class QuoteLevel:
    price: float
    volume: int
    price_delta_raw: int


@dataclass
class QuoteSnapshot:
    market_id: int
    code: str
    active1: int
    last_price: float
    pre_close_price: float
    open_price: float
    high_price: float
    low_price: float
    time_raw: int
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


def _code_marker(market_id: int, number: str) -> bytes:
    return bytes([market_id]) + number.encode()


def _find(data: bytes, needle: bytes, start: int = 0) -> int:
    return data.find(needle, start)


def _split_snapshot_records(
    data: bytes, codes: list[tuple[int, str]]
) -> list[bytes]:
    if not codes:
        return []
    starts = []
    search_from = 0
    for market_id, number in codes:
        marker = _code_marker(market_id, number)
        pos = _find(data, marker, search_from)
        if pos < 0:
            raise ValueError(f"snapshot record marker not found: {number}")
        starts.append(pos)
        search_from = pos + len(marker)
    bounds = starts + [len(data)]
    return [data[bounds[i] : bounds[i + 1]] for i in range(len(starts))]


def _parse_snapshot_record(record: bytes, code: str) -> QuoteSnapshot:
    if len(record) < 9:
        raise ValueError("truncated snapshot record")
    market_id = record[0]
    number = record[1:7].decode("ascii")
    active1 = int.from_bytes(record[7:9], "little")
    prices, offset = decode_k(record, 9)
    time_raw, offset = read_varint(record, offset)
    unknown_after_time_raw, offset = read_varint(record, offset)
    total_hand, offset = read_varint(record, offset)
    current_hand, offset = read_varint(record, offset)
    amount_raw = int.from_bytes(record[offset : offset + 4], "little")
    offset += 4
    inside_dish, offset = read_varint(record, offset)
    outer_disc, offset = read_varint(record, offset)
    unknown_after_outer_raw, offset = read_varint(record, offset)
    open_amount_raw, offset = read_varint(record, offset)
    divisor = price_divisor(code)
    bid_delta, offset = read_varint(record, offset)
    ask_delta, offset = read_varint(record, offset)
    bid_volume, offset = read_varint(record, offset)
    ask_volume, offset = read_varint(record, offset)
    bid_milli = _floor_div(prices.current_milli + bid_delta * 10, divisor)
    ask_milli = _floor_div(prices.current_milli + ask_delta * 10, divisor)
    return QuoteSnapshot(
        market_id=market_id,
        code=number,
        active1=active1,
        last_price=_milli_to_float(_floor_div(prices.current_milli, divisor)),
        pre_close_price=_milli_to_float(_floor_div(prices.last_close_milli, divisor)),
        open_price=_milli_to_float(_floor_div(prices.open_milli, divisor)),
        high_price=_milli_to_float(_floor_div(prices.high_milli, divisor)),
        low_price=_milli_to_float(_floor_div(prices.low_milli, divisor)),
        time_raw=time_raw,
        total_hand=total_hand,
        current_hand=current_hand,
        amount=get_volume(amount_raw),
        amount_raw=amount_raw,
        inside_dish=inside_dish,
        outer_disc=outer_disc,
        open_amount_raw=open_amount_raw,
        open_amount_yuan=float(open_amount_raw * 100),
        buy_levels=[QuoteLevel(_milli_to_float(bid_milli), bid_volume, bid_delta)],
        sell_levels=[QuoteLevel(_milli_to_float(ask_milli), ask_volume, ask_delta)],
        tail_raw=record[offset:],
    )


def parse_snapshots_payload_ex(
    body: bytes, codes: list[tuple[int, str]]
) -> tuple[list[QuoteSnapshot], list[str]]:
    """解析 ``0x054C`` 批量快照，**容忍部分代码无数据**（ELTDX 3.3.2 同款语义）。

    ``codes``: ``[(market_id, '000001'), ...]`` 请求顺序。

    返回 ``(snapshots, missing_numbers)``：

    - ``missing_numbers`` = 服务端**未返回**的代码（保持请求顺序）。成因可能是坏码/
      退市/停牌无报价，也可能是主站对批量请求静默丢弃尾码——后者用 ``count`` 判定：
      ``count < len(codes)`` 时，第 ``count`` 位之后的代码一律记缺失。
    - 单条记录仍按**代码标记**定位，缺失码不会导致其余记录错位（价格读的是记录内
      固定偏移，尾字段可能带走相邻记录字节，故 ``tail_raw`` 仅供排障）。

    与旧行为的差异：以前 ``count < len(codes)`` 会静默截断（尾码无声消失），
    中间某只缺数据则整批 ``ValueError``；现在两种都归到 ``missing``。
    """
    if len(body) < 4:
        raise ValueError("invalid snapshots payload")
    count = int.from_bytes(body[2:4], "little")
    if count > len(codes):
        raise ValueError(
            f"snapshot response count {count} exceeds request code count {len(codes)}"
        )
    data = body[4:]

    found: list[tuple[int, int]] = []  # [(请求索引, 记录起点)]
    search_from = 0
    for idx, (market_id, number) in enumerate(codes):
        if idx >= count:
            continue  # 服务端只回了前 count 条 → 尾部视为缺失
        pos = data.find(_code_marker(market_id, number), search_from)
        if pos < 0:
            continue
        found.append((idx, pos))
        search_from = pos + 7  # marker = 1B market + 6B code

    missing_idx = {i for i in range(len(codes))} - {i for i, _ in found}
    missing = [codes[i][1] for i in sorted(missing_idx)]

    bounds = [pos for _, pos in found] + [len(data)]
    snaps = [
        _parse_snapshot_record(data[bounds[i] : bounds[i + 1]], codes[idx][1])
        for i, (idx, _) in enumerate(found)
    ]
    return snaps, missing


def parse_snapshots_payload(
    body: bytes, codes: list[tuple[int, str]], *, on_missing: str = "raise"
) -> list[QuoteSnapshot]:
    """解析批量快照；``on_missing="raise"``（默认）时缺失码抛 :class:`MissingCodesError`。

    需要「拿到缺失清单而不抛错」用 :func:`parse_snapshots_payload_ex`。
    """
    snaps, missing = parse_snapshots_payload_ex(body, codes)
    if missing and on_missing != "skip":
        from .exceptions import MissingCodesError

        raise MissingCodesError([_prefix_of(m, n) for m, n in codes if n in missing])
    return snaps


def _prefix_of(market_id: int, number: str) -> str:
    return {0: "sz", 1: "sh", 2: "bj"}.get(market_id, "sz") + number

