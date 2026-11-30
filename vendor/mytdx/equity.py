"""本地复权系数（`0x000F` 权息事件在本地复合）。

复权**不是**「原价乘一个因子」，现金分红与配股会引入加法项，是完整的仿射变换：

    adjusted = round(raw * scale + offset, 2)

因此每种复权方式同时返回 ``scale`` 与 ``offset``，只取 ``scale`` 会算错。

单次事件公式（标签 ``1`` 字段，均为「每十股」口径）::

    D = c1  每十股现金分红
    P = c2  配股价格
    S = c3  每十股送转数量
    R = c4  每十股配股数量

    m = (10 + S + R) / 10
    c = (D - R * P) / 10

    单次前复权: scale = 1/m, offset = -c/m
    单次后复权: scale = m,   offset = c

累计：
  * 前复权：把 ``[该事件日, anchor_date]`` 内的事件按**日期从早到晚**复合
  * 后复权：把 ``[start_date, 该事件日]`` 内的事件按**日期从晚到早**复合

**锚点规则**（与服务端复权价对齐的关键）：

========== ======================== ==================================
复权模式   服务端锚点                要匹配服务端应传
========== ======================== ==================================
前复权      请求区间的**最后一天**    ``anchor_date=区间末根日期``
后复权      服务端**全历史首日**      ``start_date=上市后首根日期``
========== ======================== ==================================

``start_date`` 是「该证券**上市后第一根** K 线日期」，不是「本次请求窗口的首日」。
传成窗口首日会把窗口外的事件全部排除，后复权结果偏差极大（实测某股差 3000+）。
反过来，不传 ``start_date`` 又会把**上市前**权息记录算进来——``sz000001`` 有一条
1990-03-01 的记录（该股 1991-04-03 才上市），不排除会让后复权整体偏 1.1 倍。

最省事且不会错的用法是 :meth:`QuoteClient.get_adjustment_factors_for`，
它自己读全历史 K 线来定这两个日期。

用法见 [`docs/EXAMPLES.md`](../../docs/EXAMPLES.md)；与服务端复权价的差异说明见
[`docs/COMMANDS_7709.md`](../../docs/COMMANDS_7709.md#0x000f-股本变迁)。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Iterable, Literal

from .corporate import CapitalChangeBlock, CapitalChangeRecord
from .workday import parse_date

#: 参与复权计算的事件类别（标签 ``1`` = 除权除息）
ADJUSTMENT_CATEGORY_RAW = 1

Mode = Literal["qfq", "hfq", "none"]

#: 各复权模式的中文名
MODE_NAMES = {"qfq": "前复权", "hfq": "后复权", "none": "不复权"}


@dataclass
class AdjustmentFactor:
    """某个除权事件日期对应的累计系数。"""

    date: date
    qfq_scale: float
    qfq_offset: float
    hfq_scale: float
    hfq_offset: float

    @property
    def time(self) -> datetime:
        return datetime(self.date.year, self.date.month, self.date.day, 15, 0)

    def coefficients(self, mode: str) -> tuple[float, float]:
        if mode == "qfq":
            return self.qfq_scale, self.qfq_offset
        if mode == "hfq":
            return self.hfq_scale, self.hfq_offset
        if mode == "none":
            return 1.0, 0.0
        raise ValueError(f"mode must be qfq/hfq/none, got {mode!r}")

    def apply(self, raw: float, mode: str = "qfq") -> float:
        scale, offset = self.coefficients(mode)
        return round(raw * scale + offset, 2)


@dataclass
class AdjustmentFactorResponse:
    """一只证券的完整复权系数表（每个除权事件日期一行）。"""

    market_id: int
    code: str
    items: list[AdjustmentFactor] = field(default_factory=list)
    anchor_date: date | None = None
    start_date: date | None = None
    exchange: str = ""
    #: ``get_adjustment_factors_for`` 记录的实际 K 线区间（手工构造时为 None）
    series_first_date: tuple[int, int, int] | None = None
    series_last_date: tuple[int, int, int] | None = None

    @property
    def full_code(self) -> str:
        if self.exchange:
            return f"{self.exchange}{self.code}"
        return self.code

    @property
    def count(self) -> int:
        return len(self.items)

    @property
    def event_dates(self) -> list[date]:
        return [item.date for item in self.items]

    def coefficients_for(self, bar_date: Any, mode: str = "qfq") -> tuple[float, float]:
        """取某根 K 线应使用的 ``(scale, offset)``。

        前复权：第一条满足 ``bar_date < factor.date`` 的行；无匹配 → ``(1.0, 0.0)``
        后复权：最后一条满足 ``factor.date <= bar_date`` 的行；无匹配 → ``(1.0, 0.0)``
        """
        if mode == "none":
            return 1.0, 0.0
        target = parse_date(bar_date)
        if mode == "qfq":
            for item in self.items:                     # items 已按日期升序
                if target < item.date:
                    return item.qfq_scale, item.qfq_offset
            return 1.0, 0.0
        if mode == "hfq":
            for item in reversed(self.items):
                if item.date <= target:
                    return item.hfq_scale, item.hfq_offset
            return 1.0, 0.0
        raise ValueError(f"mode must be qfq/hfq/none, got {mode!r}")

    def apply_price(self, raw: float, bar_date: Any, mode: str = "qfq") -> float:
        scale, offset = self.coefficients_for(bar_date, mode)
        return round(raw * scale + offset, 2)

    def apply_ohlc(
        self, bar: Any, mode: str = "qfq", fields: Iterable[str] = ("open", "high", "low", "close")
    ) -> dict[str, float]:
        """对一根 K 线（``KlineBar`` 或任何带这些属性的对象）的 OHLC 套用系数。

        ``bar.time`` 是 ``(年,月,日,时,分,秒)`` 元组，``parse_date`` 直接吃。
        """
        bar_date = getattr(bar, "time", None)
        if bar_date is None:
            raise ValueError("bar has no .time attribute")
        scale, offset = self.coefficients_for(bar_date, mode)
        out: dict[str, float] = {}
        for name in fields:
            value = getattr(bar, name, None)
            if value is None:
                continue
            out[name] = round(float(value) * scale + offset, 2)
        return out

    def apply_bars(self, bars: Iterable[Any], mode: str = "qfq") -> list[dict[str, float]]:
        """批量套用，返回与输入等长的列表（每项含 ``open/high/low/close``）。"""
        return [self.apply_ohlc(bar, mode) for bar in bars]

    def describe(self) -> dict[str, Any]:
        return {
            "full_code": self.full_code,
            "events": self.count,
            "first_event": self.items[0].date.isoformat() if self.items else None,
            "last_event": self.items[-1].date.isoformat() if self.items else None,
            "anchor_date": self.anchor_date.isoformat() if self.anchor_date else None,
            "start_date": self.start_date.isoformat() if self.start_date else None,
        }


def _event_coefficients(event: CapitalChangeRecord) -> tuple[float, float]:
    """单次事件的 ``(m, c)``。``m`` 非正说明数据异常。"""
    multiplier = (10.0 + event.c3 + event.c4) / 10.0
    offset = (event.c1 - event.c4 * event.c2) / 10.0
    if multiplier <= 0:
        raise ValueError(
            f"capital-change event produces a non-positive price multiplier: "
            f"date={event.date_raw} c3={event.c3} c4={event.c4}"
        )
    return multiplier, offset


def _event_date(event: CapitalChangeRecord) -> date | None:
    raw = event.date_raw
    if not raw or raw < 19000101 or raw > 29991231:
        return None
    year, rem = divmod(raw, 10000)
    month, day = divmod(rem, 100)
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _qfq_coefficients(
    chronological: list[tuple[date, CapitalChangeRecord]],
    factor_date: date,
    anchor_date: date | None,
) -> tuple[float, float]:
    """前复权：复合 ``[factor_date, anchor_date]``，日期从早到晚。"""
    scale, offset = 1.0, 0.0
    for event_date, event in chronological:
        if event_date >= factor_date and (anchor_date is None or event_date <= anchor_date):
            multiplier, event_offset = _event_coefficients(event)
            scale /= multiplier
            offset = (offset - event_offset) / multiplier
    return scale, offset


def _hfq_coefficients(
    reverse_chronological: list[tuple[date, CapitalChangeRecord]],
    factor_date: date,
) -> tuple[float, float]:
    """后复权：复合 ``[start_date, factor_date]``，日期从晚到早。"""
    scale, offset = 1.0, 0.0
    for event_date, event in reverse_chronological:
        if event_date <= factor_date:
            multiplier, event_offset = _event_coefficients(event)
            scale *= multiplier
            offset = multiplier * offset + event_offset
    return scale, offset


def build_adjustment_factors(
    block: CapitalChangeBlock,
    *,
    anchor_date: Any = None,
    start_date: Any = None,
    exchange: str = "",
) -> AdjustmentFactorResponse:
    """从 ``0x000F`` 的股本变迁块构建复权系数表。

    :param anchor_date: 前复权事件截止日（含）。``None`` = 不设上限。
    :param start_date: 事件起点（含）。**重建一段完整 K 线时必须传第一根 K 线的日期**，
        否则早于该 K 线的上市前事件会进入累计基准，造成显著偏差。
    """
    resolved_anchor = None if anchor_date in (None, "") else parse_date(anchor_date)
    resolved_start = None if start_date in (None, "") else parse_date(start_date)
    if (
        resolved_anchor is not None
        and resolved_start is not None
        and resolved_anchor < resolved_start
    ):
        raise ValueError("anchor_date must not be earlier than start_date")

    events: list[tuple[int, date, CapitalChangeRecord]] = []
    for index, record in enumerate(block.records):
        if record.category_raw != ADJUSTMENT_CATEGORY_RAW:
            continue
        event_date = _event_date(record)
        if event_date is None:
            continue
        if resolved_start is not None and event_date < resolved_start:
            continue
        events.append((index, event_date, record))

    # 同日多条保持服务端原始顺序（稳定排序）
    chronological = [
        (event_date, record)
        for _, event_date, record in sorted(events, key=lambda item: item[1])
    ]
    reverse_chronological = [
        (event_date, record)
        for _, event_date, record in sorted(
            events, key=lambda item: (-item[1].toordinal(), item[0])
        )
    ]
    event_dates = sorted({event_date for _, event_date, _ in events})

    items = []
    for event_date in event_dates:
        qfq_scale, qfq_offset = _qfq_coefficients(
            chronological, event_date, resolved_anchor
        )
        hfq_scale, hfq_offset = _hfq_coefficients(reverse_chronological, event_date)
        items.append(
            AdjustmentFactor(
                date=event_date,
                qfq_scale=qfq_scale,
                qfq_offset=qfq_offset,
                hfq_scale=hfq_scale,
                hfq_offset=hfq_offset,
            )
        )

    market_names = {0: "sz", 1: "sh", 2: "bj"}
    return AdjustmentFactorResponse(
        market_id=block.market_id,
        code=block.code,
        items=items,
        anchor_date=resolved_anchor,
        start_date=resolved_start,
        exchange=exchange or market_names.get(block.market_id, ""),
    )
