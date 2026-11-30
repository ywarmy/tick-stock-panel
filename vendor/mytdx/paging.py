"""自动翻页：把「一次请求只能拿一页」的命令封装成「一次拿全」。

覆盖三类：

* **代码表**（``0x044D``）：``start`` 为 u32，按 ``len(page)`` 前进，空页结束
* **K 线**（``0x052D``）：``start`` 为 u16（上限 65535），**页内升序、页间向历史走**，
  所以翻页要「往前拼」，最终输出整体升序
* **逐笔**（``0x0FC5``/``0x0FC6``）：``start`` 为 u16，同 K 线语义

所有生成器都是**惰性**的，``all_*`` 包装器一次性物化并返回与单页同类型的对象。
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Iterator

from .classify import CATEGORY_A_SHARE, CATEGORY_B_SHARE, CATEGORY_ETF, CATEGORY_INDEX
from .exceptions import ProtocolError
from .klines import KlineBar, KlineSeries
from .trades import TradePage, TradeTick

if TYPE_CHECKING:  # pragma: no cover
    from .client import QuoteClient

#: 代码表单页上限（服务端硬上限）
MAX_CODE_PAGE_SIZE = 1600
DEFAULT_CODE_PAGE_SIZE = 1600
#: 逐笔单页上限
MAX_TRADE_PAGE_SIZE = 1800
DEFAULT_TRADE_PAGE_SIZE = 1800
#: K 线单页上限（服务端会截断，保守取 800）
MAX_KLINE_PAGE_SIZE = 800
DEFAULT_KLINE_PAGE_SIZE = 800

#: ``start`` 字段是 u16，超过这个值无法表达
MAX_START = 0xFFFF

MARKETS = ("sh", "sz", "bj")


def _check_page_size(value: int, maximum: int, label: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{label} page_size must be an int, got {type(value).__name__}")
    if value <= 0 or value > maximum:
        raise ValueError(f"{label} page_size must be between 1 and {maximum}, got {value}")


def _check_start(start: int) -> None:
    if start > MAX_START:
        raise ProtocolError(
            f"pagination start {start} exceeds the u16 protocol limit ({MAX_START}); "
            f"the server cannot express this offset — narrow the request instead"
        )


# ------------------------------------------------------------------ 代码表


def iter_security_codes(
    client: "QuoteClient",
    market: str,
    *,
    page_size: int = DEFAULT_CODE_PAGE_SIZE,
) -> Iterator[Any]:
    """惰性遍历一个市场的全部证券。"""
    _check_page_size(page_size, MAX_CODE_PAGE_SIZE, "code list")
    start = 0
    while True:
        page = client.get_security_list(market, start=start, limit=page_size)
        if not page:
            return
        yield from page
        start += len(page)
        if len(page) < page_size:
            return


def all_security_codes(
    client: "QuoteClient",
    markets: Any = None,
    *,
    page_size: int = DEFAULT_CODE_PAGE_SIZE,
) -> list[Any]:
    """遍历多个市场（默认沪深京）的全部证券，返回 ``list[SecurityCode]``。"""
    if markets is None:
        markets = MARKETS
    if isinstance(markets, str):
        markets = [markets]
    out: list[Any] = []
    for market in markets:
        out.extend(iter_security_codes(client, market, page_size=page_size))
    return out


def filter_security_codes(items: Any, category: Any = None, *, board: str | None = None) -> list[Any]:
    """按类别/板块筛选代码表。``category`` 可为单个值或集合。"""
    result = []
    for item in items:
        if category is not None:
            wanted = {category} if isinstance(category, str) else set(category)
            if getattr(item, "category", None) not in wanted:
                continue
        if board is not None and getattr(item, "board", None) != board:
            continue
        result.append(item)
    return result


def security_code_strings(items: Any, category: Any = None) -> list[str]:
    """取 ``full_code`` 字符串列表（可直接喂给 ``batch_*``）。"""
    return [item.full_code for item in filter_security_codes(items, category)]


def all_a_shares(client: "QuoteClient", markets: Any = None) -> list[str]:
    """全市场 **A 股**代码（不含 B 股），含创业板/科创板/北交所。"""
    return security_code_strings(all_security_codes(client, markets), CATEGORY_A_SHARE)


def all_stocks(client: "QuoteClient", markets: Any = None) -> list[str]:
    """A 股 + B 股（与上游 ``all_stocks`` 语义一致）。"""
    return security_code_strings(
        all_security_codes(client, markets), (CATEGORY_A_SHARE, CATEGORY_B_SHARE)
    )


def all_etfs(client: "QuoteClient", markets: Any = None) -> list[str]:
    return security_code_strings(all_security_codes(client, markets), CATEGORY_ETF)


def all_indices(client: "QuoteClient", markets: Any = None) -> list[str]:
    return security_code_strings(all_security_codes(client, markets), CATEGORY_INDEX)


# ------------------------------------------------------------------ K 线


def iter_klines(
    client: "QuoteClient",
    code: str,
    period: str = "day",
    *,
    kind: str = "auto",
    page_size: int = DEFAULT_KLINE_PAGE_SIZE,
    max_bars: int | None = None,
    start: int = 0,
) -> Iterator[KlineBar]:
    """惰性遍历 K 线，**时间升序**（最早 → 最新）。

    实现要点：响应页内升序、``start`` 向历史方向前进，因此先把各页收进列表，
    最后 ``reversed(pages)`` 展开——这样既得到整体升序，又保留同一时间戳内的
    服务端原始顺序（不靠排序，避免把同日多根的顺序打乱）。
    """
    _check_page_size(page_size, MAX_KLINE_PAGE_SIZE, "kline")
    if max_bars is not None and max_bars <= 0:
        raise ValueError("max_bars must be positive or None")
    pages: list[list[KlineBar]] = []
    total = 0
    offset = start
    while True:
        _check_start(offset)
        page = client.get_klines(code, period, start=offset, count=page_size, kind=kind)
        bars = page.bars
        if not bars:
            break
        pages.append(bars)
        total += len(bars)
        if len(bars) < page_size:
            break
        if max_bars is not None and total >= max_bars:
            break
        offset += len(bars)

    ordered = [bar for chunk in reversed(pages) for bar in chunk]
    if max_bars is not None and len(ordered) > max_bars:
        ordered = ordered[-max_bars:]          # 保留最近的 max_bars 根
    yield from ordered


def all_klines(
    client: "QuoteClient",
    code: str,
    period: str = "day",
    *,
    kind: str = "auto",
    page_size: int = DEFAULT_KLINE_PAGE_SIZE,
    max_bars: int | None = None,
) -> KlineSeries:
    """一次拿全该证券该周期的可用 K 线（时间升序）。"""
    bars = list(iter_klines(client, code, period, kind=kind, page_size=page_size, max_bars=max_bars))
    probe = client.get_klines(code, period, start=0, count=1, kind=kind)
    return KlineSeries(request=probe.request, bars=bars)


# ------------------------------------------------------------------ 逐笔


def _combine_ticks(
    pages: list[TradePage], trading_date: Any = None
) -> TradePage:
    """把多页逐笔按「页间倒序、页内保序」合成一页（时间升序）。"""
    ticks: list[TradeTick] = [tick for page in reversed(pages) for tick in page.ticks]
    first = pages[0]
    return TradePage(
        code=first.code,
        start=0,
        request_count=len(ticks),
        ticks=ticks,
        price_base_raw_f32=first.price_base_raw_f32,
        trading_date=first.trading_date if trading_date is None else trading_date,
    )


def iter_tick_pages(
    client: "QuoteClient",
    code: str,
    trading_date: Any = None,
    *,
    page_size: int = DEFAULT_TRADE_PAGE_SIZE,
    max_pages: int | None = None,
) -> Iterator[TradePage]:
    """惰性逐页拉取逐笔（``trading_date`` 为 ``None`` 表示当日）。"""
    _check_page_size(page_size, MAX_TRADE_PAGE_SIZE, "trade")
    if max_pages is not None and max_pages <= 0:
        raise ValueError("max_pages must be positive or None")
    offset = 0
    pages = 0
    while True:
        _check_start(offset)
        if trading_date is None:
            page = client.get_ticks_today(code, start=offset, count=page_size)
        else:
            page = client.get_ticks_history(code, trading_date, start=offset, count=page_size)
        pages += 1
        yield page
        if not page.ticks:
            return
        if max_pages is not None and pages >= max_pages:
            # 再多也无法在一次请求内表达（start 是 u16），必须显式告知而不是静默截断
            if offset + len(page.ticks) > MAX_START:
                return
            raise RuntimeError(
                f"tick pagination reached max_pages={max_pages} before an empty page; "
                f"pass a larger max_pages or max_pages=None to fetch everything"
            )
        offset += len(page.ticks)
        if offset > MAX_START:
            raise ProtocolError(
                f"tick pagination offset {offset} exceeds the u16 protocol limit "
                f"({MAX_START}); the server cannot return more trades for this day"
            )


def all_ticks(
    client: "QuoteClient",
    code: str,
    trading_date: Any = None,
    *,
    page_size: int = DEFAULT_TRADE_PAGE_SIZE,
    max_pages: int | None = None,
) -> TradePage:
    """一次拿全当日或指定交易日的全部逐笔（时间升序）。"""
    pages = list(
        iter_tick_pages(client, code, trading_date, page_size=page_size, max_pages=max_pages)
    )
    pages = [page for page in pages if page.ticks]
    if not pages:
        probe = (
            client.get_ticks_today(code, start=0, count=1)
            if trading_date is None
            else client.get_ticks_history(code, trading_date, start=0, count=1)
        )
        return TradePage(
            code=probe.code,
            start=0,
            request_count=0,
            ticks=[],
            price_base_raw_f32=probe.price_base_raw_f32,
            trading_date=probe.trading_date,
        )
    return _combine_ticks(pages, trading_date=trading_date)


def iter_ticks(
    client: "QuoteClient",
    code: str,
    trading_date: Any = None,
    *,
    page_size: int = DEFAULT_TRADE_PAGE_SIZE,
    max_pages: int | None = None,
) -> Iterator[TradeTick]:
    """惰性遍历逐笔，时间升序。"""
    yield from all_ticks(
        client, code, trading_date, page_size=page_size, max_pages=max_pages
    ).ticks
