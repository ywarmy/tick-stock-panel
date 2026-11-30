"""交易日历服务。

两种工作模式：

* **离线（默认）**：仅按「周一至周五」判断，适合日期归一化与单元测试。
* **联机**：绑定一个 ``QuoteClient`` 后，从基准指数（默认 ``sh000001``）的
  日线序列加载**真实交易日**，自动排除法定节假日与临时休市。

::

    from mytdx import QuoteClient, WorkdayService

    with QuoteClient() as c:
        cal = WorkdayService(client=c)
        cal.refresh()                      # 拉取真实交易日
        cal.is_workday("2026-10-01")       # False（国庆）
        cal.previous_workday()             # 上一个交易日
        cal.next_workday()                 # 下一个交易日

也可以用显式日期表构造（适合已有本地日历文件的场景）::

    cal = WorkdayService(days=["2026-10-09", "2026-10-12"])
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Iterator

__all__ = ["WorkdayService", "parse_date", "yyyymmdd"]

# 基准指数：上证指数日线覆盖全部 A 股交易日，且历史最长。
DEFAULT_BENCHMARK = "sh000001"
# 单次 0x052D 请求最多取多少根日线（服务端上限 ~800）。
_PAGE_SIZE = 800
# 最多翻多少页（800 × 20 ≈ 44 年，足够覆盖任何使用场景）。
_MAX_PAGES = 20


def parse_date(value: Any) -> date:
    """把下列形式统一成 ``date``：

    * ``None`` → 今天
    * ``date`` / ``datetime``
    * ``"YYYY-MM-DD"`` / ``"YYYYMMDD"`` / ``"YYYY/MM/DD"``
    * ``yyyymmdd`` 整数（如 ``20261016``）
    * **元组/列表** ``(年, 月, 日[, 时, 分, 秒])`` —— ``KlineBar.time`` 就是这个形状

    无法解析时抛 ``ValueError``。
    """
    if value is None:
        return date.today()
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (tuple, list)):
        if len(value) < 3:
            raise ValueError(f"invalid date sequence: {value!r}")
        year, month, day = (int(value[0]), int(value[1]), int(value[2]))
        return date(year, month, day)
    if isinstance(value, int):
        if value < 19000101 or value > 29991231:
            raise ValueError(f"invalid yyyymmdd: {value}")
        year, rem = divmod(value, 10000)
        month, day = divmod(rem, 100)
        return date(year, month, day)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return date.today()
        for fmt in ("%Y-%m-%d", "%Y%m%d", "%Y/%m/%d", "%Y-%m-%d %H:%M:%S"):
            try:
                return datetime.strptime(text, fmt).date()
            except ValueError:
                continue
        raise ValueError(f"invalid date string: {value!r}")
    raise ValueError(f"invalid date: {value!r}")


def yyyymmdd(value: Any = None) -> int:
    """转成协议用的 ``yyyymmdd`` 整数。"""
    d = parse_date(value)
    return d.year * 10000 + d.month * 100 + d.day


@dataclass
class WorkdayService:
    """交易日历。

    :param client: 可选 ``QuoteClient``；为 ``None`` 时退化为「工作日 = 周一到周五」。
    :param benchmark_code: 用于加载交易日的基准指数，默认 ``sh000001``。
    :param days: 显式交易日列表（与 ``client`` 互斥，优先使用）。
    """

    client: Any = None
    benchmark_code: str = DEFAULT_BENCHMARK
    days: list[Any] | None = None

    _days: list[date] = field(default_factory=list, init=False, repr=False)
    _day_set: set[date] = field(default_factory=set, init=False, repr=False)
    _loaded: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.days is not None:
            self._set_days([parse_date(d) for d in self.days])

    # ------------------------------------------------------------ 内部

    def _set_days(self, days: list[date]) -> None:
        unique = sorted(set(days))
        self._days = unique
        self._day_set = set(unique)
        self._loaded = True

    def _ensure_loaded(self) -> None:
        if not self._loaded:
            self.refresh()

    @property
    def offline(self) -> bool:
        """无客户端且无显式日期表 → 离线模式（仅按星期判断）。"""
        return self.client is None and not self._loaded

    # ------------------------------------------------------------ 加载

    def refresh(self) -> int:
        """重新加载交易日，返回交易日总数。

        无客户端时清空日期表并返回 0（进入离线模式）。
        """
        if self.client is None:
            if self.days is not None:
                self._set_days([parse_date(d) for d in self.days])
                return len(self._days)
            self._days = []
            self._day_set = set()
            self._loaded = False
            return 0

        collected: list[date] = []
        start = 0
        for _ in range(_MAX_PAGES):
            series = self.client.get_klines(
                self.benchmark_code, period="day", start=start, count=_PAGE_SIZE
            )
            bars = getattr(series, "bars", None) or []
            if not bars:
                break
            for bar in bars:
                when = getattr(bar, "time", None)
                if when is None:
                    continue
                collected.append(parse_date(when))
            if len(bars) < _PAGE_SIZE:
                break
            start += len(bars)

        self._set_days(collected)
        return len(self._days)

    def clear(self) -> None:
        """清空缓存，下次判断时重新加载。"""
        self._days = []
        self._day_set = set()
        self._loaded = False

    # ------------------------------------------------------------ 归一化

    def today(self) -> date:
        return parse_date(None)

    def normalize(self, value: Any = None) -> date:
        return parse_date(value)

    def text(self, value: Any = None) -> str:
        return self.normalize(value).isoformat()

    def same_day(self, left: Any, right: Any) -> bool:
        return self.normalize(left) == self.normalize(right)

    # ------------------------------------------------------------ 判断

    def is_workday(self, value: Any = None) -> bool:
        """``value`` 是否为交易日。"""
        target = self.normalize(value)
        if self.client is None and not self._loaded:
            return target.weekday() < 5
        self._ensure_loaded()
        if not self._days:
            # 加载失败（无数据）时退回星期判断，不静默给出错误答案
            return target.weekday() < 5
        return target in self._day_set

    def today_is_workday(self) -> bool:
        return self.is_workday(None)

    # ------------------------------------------------------------ 序列

    def range(
        self, start: Any, end: Any, *, descending: bool = False
    ) -> list[date]:
        """``[start, end]`` 闭区间内的全部交易日。"""
        lo, hi = self.normalize(start), self.normalize(end)
        if lo > hi:
            lo, hi = hi, lo
        if self.client is None and not self._loaded:
            return _weekday_range(lo, hi, descending)
        self._ensure_loaded()
        if not self._days:
            return _weekday_range(lo, hi, descending)
        left = bisect_left(self._days, lo)
        right = bisect_right(self._days, hi)
        found = self._days[left:right]
        return list(reversed(found)) if descending else found

    def iter_days(
        self, start: Any, end: Any, *, descending: bool = False
    ) -> Iterator[date]:
        yield from self.range(start, end, descending=descending)

    def count(self, start: Any, end: Any) -> int:
        """区间内交易日数量（不构造列表）。"""
        lo, hi = self.normalize(start), self.normalize(end)
        if lo > hi:
            lo, hi = hi, lo
        if self.client is None and not self._loaded:
            return len(_weekday_range(lo, hi))
        self._ensure_loaded()
        if not self._days:
            return len(_weekday_range(lo, hi))
        return bisect_right(self._days, hi) - bisect_left(self._days, lo)

    # ------------------------------------------------------------ 前后交易日

    def next_workday(
        self, value: Any = None, *, include_self: bool = False
    ) -> date | None:
        """下一个交易日；超出已知范围时返回 ``None``。"""
        return self._shift(value, +1, include_self)

    def previous_workday(
        self, value: Any = None, *, include_self: bool = False
    ) -> date | None:
        """上一个交易日；超出已知范围时返回 ``None``。"""
        return self._shift(value, -1, include_self)

    def _shift(self, value: Any, direction: int, include_self: bool) -> date | None:
        target = self.normalize(value)
        if self.client is None and not self._loaded:
            # 离线：按星期推算
            step = 0 if include_self else direction
            cursor = target + timedelta(days=step)
            for _ in range(14):
                if cursor.weekday() < 5:
                    return cursor
                cursor += timedelta(days=direction)
            return None

        self._ensure_loaded()
        if not self._days:
            return None
        if include_self and target in self._day_set:
            return target
        if direction > 0:
            idx = bisect_right(self._days, target)
            return self._days[idx] if idx < len(self._days) else None
        idx = bisect_left(self._days, target) - 1
        return self._days[idx] if idx >= 0 else None

    # ------------------------------------------------------------ 元信息

    @property
    def loaded_days(self) -> int:
        return len(self._days)

    @property
    def first_day(self) -> date | None:
        return self._days[0] if self._days else None

    @property
    def last_day(self) -> date | None:
        return self._days[-1] if self._days else None

    def describe(self) -> dict[str, Any]:
        """诊断用摘要。"""
        return {
            "mode": "offline(weekday)" if self.offline else "calendar",
            "benchmark": self.benchmark_code,
            "loaded_days": len(self._days),
            "first_day": self.first_day.isoformat() if self.first_day else None,
            "last_day": self.last_day.isoformat() if self.last_day else None,
            "today": self.today().isoformat(),
            "today_is_workday": self.today_is_workday(),
        }


def _weekday_range(lo: date, hi: date, descending: bool = False) -> list[date]:
    out: list[date] = []
    cursor = lo
    while cursor <= hi:
        if cursor.weekday() < 5:
            out.append(cursor)
        cursor += timedelta(days=1)
    return list(reversed(out)) if descending else out
