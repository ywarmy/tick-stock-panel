"""组合层 helpers：涨跌停 / 股本 / 个股档案 / 题材。

全部由现有公开 API 组合而成（``QuoteClient`` 的快照/K线/股本变迁/财务、
``WorkdayService`` 日历、``F10Client`` 7615 网关），不解析任何新协议帧。
语义对齐 eltdx ``helpers`` 同名接口，供 strategy_monitor 与面板迁移消费。

涨跌停口径（``daily_price_limits``）：
- 昨收取**不复权**日线最近一根（date < trade_date）的 close；
- 若 trade_date 当日有 0x000f 股本变迁事件（category_raw == 1，送转/配股），
  按事件逐个反推：``pre_close = (pre_close - offset) / multiplier``，
  其中 ``multiplier = (10 + c3 + c4) / 10``、``offset = (c1 - c4*c2) / 10``；
- 新股上市首 5 个交易日（含上市日，按交易日历计数）无涨跌幅限制；
- 板块比例：北交所 30%、科创 688/创业板 30 20%、主板 10%（ST 名称仅影响
  ``limit_rule`` 标签，比例同为 10%）。

``daily_share_capital`` 说明：总股本/流通股本来自 0x0203 财务快照；
自由流通股本需要 zhb.zip 统计包（eltdx shortline 资源），mytdx 不内置，
恒为 ``None`` —— 面板流通市值用 ``circulating_shares`` 即可。
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import TYPE_CHECKING, Any

from .workday import parse_date
from .klines import KlinesRequest, TYPE_KLINES as _TYPE_KLINES
from .klines import parse_klines_payload as _parse_klines_payload

if TYPE_CHECKING:
    from .client import QuoteClient

_FINANCE_BATCH = 80
_SNAPSHOT_BATCH = 80
_MAX_KLINE_PAGE = 800
_KLINE_WORKERS = 8

_MARKET_NAMES = {0: "sz", 1: "sh", 2: "bj"}


# ---------------------------------------------------------------- dataclasses


@dataclass(frozen=True, slots=True)
class DailyPriceLimit:
    full_code: str
    trade_date: Any | None
    name: str | None
    pre_close_trade_date: Any | None
    pre_close: float | None
    limit_up_price: float | None
    limit_down_price: float | None
    limit_ratio_pct: float | None
    limit_rule: str
    limit_status: str
    pre_close_source: str | None


@dataclass(frozen=True, slots=True)
class DailyPriceLimitTable:
    codes: tuple[str, ...]
    rows: tuple[DailyPriceLimit, ...]

    @property
    def count(self) -> int:
        return len(self.rows)

    def by_code(self, full_code: str) -> DailyPriceLimit | None:
        for row in self.rows:
            if row.full_code == full_code:
                return row
        return None


@dataclass(frozen=True, slots=True)
class DailyShareCapital:
    full_code: str
    trade_date: Any | None
    total_shares: float | None
    circulating_shares: float | None
    free_float_shares: float | None
    finance_updated_date: Any | None
    share_source: str


@dataclass(frozen=True, slots=True)
class DailyShareCapitalTable:
    codes: tuple[str, ...]
    rows: tuple[DailyShareCapital, ...]

    @property
    def count(self) -> int:
        return len(self.rows)

    def by_code(self, full_code: str) -> DailyShareCapital | None:
        for row in self.rows:
            if row.full_code == full_code:
                return row
        return None


@dataclass(frozen=True, slots=True)
class StockProfile:
    full_code: str
    exchange: str
    market_id: int | None
    code: str
    name: str | None
    last_price: float | None
    pre_close_price: float | None
    open_price: float | None
    high_price: float | None
    low_price: float | None
    volume_hand: int | None
    amount: float | None
    circulating_shares: float | None
    total_shares: float | None
    turnover_rate: float | None
    circulating_market_value: float | None
    total_market_value: float | None
    ipo_date: Any | None
    updated_date: Any | None


@dataclass(frozen=True, slots=True)
class StockProfileTable:
    codes: tuple[str, ...]
    rows: tuple[StockProfile, ...]

    @property
    def count(self) -> int:
        return len(self.rows)

    def by_code(self, full_code: str) -> StockProfile | None:
        for row in self.rows:
            if row.full_code == full_code:
                return row
        return None


@dataclass(frozen=True, slots=True)
class StockTopic:
    topic_id: str | None
    topic_name: str | None
    relation_level: float | None
    selected_date: Any | None
    topic_date: Any | None
    reason: str | None
    detail_id: str | None
    category_raw: Any | None
    source: str
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class StockTopics:
    code: str
    topics: tuple[StockTopic, ...]

    @property
    def count(self) -> int:
        return len(self.topics)


# ------------------------------------------------------------- HelperApi


class HelperApi:
    """组合层 helpers；挂载于 ``QuoteClient.helpers``（惰性创建）。

    :param client: :class:`~mytdx.QuoteClient` 实例。
    :param workdays: 可选 :class:`~mytdx.WorkdayService`；缺省用库默认实例
        （首次访问会拉取基准指数日历，离线/测试场景建议注入固定实例）。
    :param f10: 可选 :class:`~mytdx.F10Client`；缺省用库默认配置。
    """

    def __init__(
        self,
        client: QuoteClient,
        *,
        workdays: Any | None = None,
        f10: Any | None = None,
    ) -> None:
        self._client = client
        if workdays is None:
            from .workday import WorkdayService

            workdays = WorkdayService()
        if f10 is None:
            from .f10 import F10Client

            f10 = F10Client()
        self._workdays = workdays
        self._f10 = f10
        self._security_cache: dict[str, dict[str, Any]] = {}
        self._finance_cache: dict[tuple[str, ...], dict[str, Any]] = {}

    def clear_cache(self) -> None:
        self._security_cache.clear()
        self._finance_cache.clear()

    # ---- 涨跌停 ----

    def daily_price_limits(
        self,
        codes: str | Sequence[str] | None = None,
        *,
        trade_date: Any,
    ) -> DailyPriceLimitTable:
        """计算指定交易日的涨跌停价（昨收不复权 K线 + 当日股本变迁反推）。"""
        full_codes = self._code_list(codes) or list(self._client.get_all_a_shares())
        target = self._workdays.normalize(trade_date)
        if not self._workdays.is_workday(target):
            raise ValueError(f"trade_date is not a trading day: {target.isoformat()}")
        security_map = self._security_map(full_codes)
        kline_map = self._kline_previous_close_map(full_codes, target)
        finance_map = self._finance_map(full_codes)
        event_map = self._today_capital_change_map(full_codes, target)
        rows = []
        for full_code in full_codes:
            kline = kline_map.get(full_code)
            pre_close_date = kline[0] if kline else self._workdays.previous_workday(target)
            pre_close = kline[1] if kline else None
            rows.append(
                build_daily_price_limit(
                    full_code,
                    target,
                    pre_close_date,
                    security_map.get(full_code),
                    pre_close,
                    event_map.get(full_code, ()),
                    is_new_stock_phase(
                        _finance_field(finance_map.get(full_code), "ipo_date"),
                        target,
                        self._workdays,
                    ),
                ),
            )
        return DailyPriceLimitTable(codes=tuple(full_codes), rows=tuple(rows))

    # ---- 股本 ----

    def daily_share_capital(
        self,
        codes: str | Sequence[str] | None = None,
    ) -> DailyShareCapitalTable:
        """总股本/流通股本（0x0203 财务快照）；自由流通股本恒 None（需 zhb.zip）。"""
        full_codes = self._code_list(codes) or list(self._client.get_all_a_shares())
        finance_map = self._finance_map(full_codes)
        rows = []
        for full_code in full_codes:
            finance = finance_map.get(full_code)
            total = _finance_field(finance, "zong_gu_ben")
            circulating = _finance_field(finance, "liu_tong_gu_ben")
            sources = []
            if total is not None or circulating is not None:
                sources.append("finance_snapshot")
            rows.append(
                DailyShareCapital(
                    full_code=full_code,
                    trade_date=None,
                    total_shares=total,
                    circulating_shares=circulating,
                    free_float_shares=None,
                    finance_updated_date=_finance_field(finance, "updated_date"),
                    share_source="+".join(sources) or "missing",
                ),
            )
        return DailyShareCapitalTable(codes=tuple(full_codes), rows=tuple(rows))

    # ---- 个股档案 ----

    def stock_profile_table(
        self,
        codes: str | Sequence[str],
    ) -> StockProfileTable:
        """快照 + 代码表名称 + 财务股本合成一行档案（换手率/市值现算）。"""
        full_codes = self._code_list(codes)
        quote_map: dict[str, Any] = {}
        for start in range(0, len(full_codes), _SNAPSHOT_BATCH):
            batch = full_codes[start : start + _SNAPSHOT_BATCH]
            for snap in self._client.get_snapshot(batch):
                quote_map[getattr(snap, "full_code", "") or _full_from_snapshot(snap)] = snap
        security_map = self._security_map(full_codes)
        finance_map = self._finance_map(full_codes)
        rows = tuple(
            build_stock_profile(
                full_code,
                quote_map.get(full_code),
                security_map.get(full_code),
                finance_map.get(full_code),
            )
            for full_code in full_codes
        )
        return StockProfileTable(codes=tuple(full_codes), rows=rows)

    # ---- 题材 ----

    def stock_topics(self, code: str) -> StockTopics:
        """个股全部题材（7615 题材 ID 列表 + 热点题材详情合并）。"""
        full_code = normalize_full_code(code)
        code6 = full_code[2:]
        merged: dict[str, dict[str, Any]] = {}
        order: list[str] = []

        for row in self._f10.topic_ids(code6).rows:
            topic_id = _text(_pick(row, "t001", "id", "topic_id"))
            topic_name = _text(_pick(row, "t002", "ztmc", "topic_name"))
            key = _topic_key(topic_id, topic_name)
            if key not in merged:
                merged[key] = {"source": set(), "raw": {}}
                order.append(key)
            merged[key].update({"topic_id": topic_id, "topic_name": topic_name})
            merged[key]["source"].add("topic_ids")
            merged[key]["raw"]["topic_ids"] = dict(row)

        for row in self._f10.hot_topics(code6).rows:
            topic_id = _text(_pick(row, "id", "t001", "topic_id"))
            topic_name = _text(_pick(row, "ztmc", "t002", "topic_name"))
            key = _topic_key(topic_id, topic_name)
            if key not in merged:
                merged[key] = {"source": set(), "raw": {}}
                order.append(key)
            merged[key].update(
                {
                    "topic_id": topic_id,
                    "topic_name": topic_name,
                    "relation_level": _float(_pick(row, "gld", "relation_level")),
                    "selected_date": _pick(row, "rxsj", "selected_date"),
                    "topic_date": _pick(row, "ztrq", "topic_date"),
                    "reason": _text(_pick(row, "ztnr", "reason")),
                    "detail_id": _text(_pick(row, "arec", "detail_id")),
                    "category_raw": _pick(row, "sslb", "category_raw"),
                },
            )
            merged[key]["source"].add("hot_topics")
            merged[key]["raw"]["hot_topics"] = dict(row)

        topics = tuple(
            StockTopic(
                topic_id=merged[key].get("topic_id"),
                topic_name=merged[key].get("topic_name"),
                relation_level=merged[key].get("relation_level"),
                selected_date=merged[key].get("selected_date"),
                topic_date=merged[key].get("topic_date"),
                reason=merged[key].get("reason"),
                detail_id=merged[key].get("detail_id"),
                category_raw=merged[key].get("category_raw"),
                source="+".join(sorted(merged[key]["source"])),
                raw=dict(merged[key].get("raw", {})),
            )
            for key in order
        )
        return StockTopics(code=full_code, topics=topics)

    # ---- 内部 ----

    def _code_list(self, codes: str | Sequence[str] | None) -> list[str]:
        if codes is None:
            return []
        if isinstance(codes, str):
            return [normalize_full_code(codes)]
        return [normalize_full_code(code) for code in codes]

    def _security_map(self, full_codes: Sequence[str]) -> dict[str, Any]:
        markets = sorted({code[:2] for code in full_codes})
        result: dict[str, Any] = {}
        for market in markets:
            rows = self._security_cache.get(market)
            if rows is None:
                market_id = {"sz": 0, "sh": 1, "bj": 2}[market]
                rows = {}
                for item in self._client.get_security_list(market, 0, 1600):
                    rows.setdefault(item.code, item)
                # 单页 1600 不够时继续翻页
                start = 1600
                while True:
                    page = self._client.get_security_list(market, start, 1600)
                    if not page:
                        break
                    for item in page:
                        rows.setdefault(item.code, item)
                    if len(page) < 1600:
                        break
                    start += 1600
                self._security_cache[market] = rows
            result.update({f"{market}{c}": item for c, item in rows.items()})
        return result

    def _finance_map(self, full_codes: Sequence[str]) -> dict[str, Any]:
        key = tuple(full_codes)
        cached = self._finance_cache.get(key)
        if cached is not None:
            return cached
        result: dict[str, Any] = {}
        for start in range(0, len(full_codes), _FINANCE_BATCH):
            batch = full_codes[start : start + _FINANCE_BATCH]
            try:
                for rec in self._client.get_finance(list(batch)):
                    result.setdefault(f"{_MARKET_NAMES.get(rec.market_id, 'sz')}{rec.code}", rec)
            except Exception:
                continue
        self._finance_cache[key] = result
        return result

    def _kline_previous_close_map(
        self, full_codes: Sequence[str], trade_date: date
    ) -> dict[str, tuple[date, float]]:
        def fetch(code: str, session: Any = None) -> tuple[str, tuple[date, float] | None]:
            try:
                session = session if session is not None else getattr(self._client, "_session", None)
                if session is not None:
                    req = KlinesRequest(
                        code=code, period="day", start=0, count=_MAX_KLINE_PAGE, kind="stock"
                    )
                    resp = session.request(session._next_msg_id(0), _TYPE_KLINES, req.payload())
                    series = _parse_klines_payload(resp.body, req)
                else:
                    # 测试替身等无 _session 的客户端：走公开方法
                    series = self._client.get_klines(
                        code, "day", start=0, count=_MAX_KLINE_PAGE, kind="stock", adjust=0
                    )
                prior = [
                    (date(*bar.time[:3]), bar)
                    for bar in getattr(series, "bars", ()) or ()
                    if date(*bar.time[:3]) < trade_date
                ]
                if prior:
                    bar_date, latest = prior[-1]
                    return code, (bar_date, float(latest.close))
            except Exception:
                pass
            return code, None

        # ⚠️ QuoteClient 单连接非线程安全：多 worker 必须走 _batch_harness 会话克隆
        workers = min(_KLINE_WORKERS, max(1, len(full_codes)))
        harness = getattr(self._client, "_batch_harness", None)
        factory, closer = harness(workers) if harness else (None, None)
        from .batch import run_parallel

        outcome = run_parallel(
            list(full_codes),
            fetch,
            workers=workers,
            key=lambda c: c,
            on_error="collect",
            session_factory=factory,
            close_factory=closer,
        )
        return {
            code: value[1]
            for code, value in outcome.results.items()
            if value is not None and value[1] is not None
        }

    def _today_capital_change_map(
        self, full_codes: Sequence[str], trade_date: date
    ) -> dict[str, tuple[Any, ...]]:
        if not full_codes:
            return {}
        try:
            blocks = self._client.get_capital_changes(list(full_codes))
        except Exception:
            return {}
        raw = trade_date.year * 10000 + trade_date.month * 100 + trade_date.day
        event_map: dict[str, tuple[Any, ...]] = {}
        for block in blocks:
            events = tuple(
                record
                for record in (block.records or ())
                if record.category_raw == 1 and record.date_raw == raw
            )
            if events:
                event_map[f"{_MARKET_NAMES.get(block.market_id, 'sz')}{block.code}"] = events
        return event_map


# ------------------------------------------------------- 纯函数（可单测）


def build_daily_price_limit(
    full_code: str,
    trade_date: Any,
    pre_close_trade_date: Any | None,
    security: Any | None,
    kline_pre_close: float | None,
    events: Sequence[Any] = (),
    new_stock_phase: bool = False,
) -> DailyPriceLimit:
    name = getattr(security, "name", None)
    pre_close = kline_pre_close
    pre_close_source = "kline_unadjusted" if pre_close is not None else None
    if pre_close is not None and events:
        try:
            for event in events:
                multiplier = (10.0 + float(event.c3) + float(event.c4)) / 10.0
                offset = (float(event.c1) - float(event.c4) * float(event.c2)) / 10.0
                if multiplier <= 0:
                    raise ValueError("non-positive capital-change multiplier")
                pre_close = (pre_close - offset) / multiplier
            pre_close_source = f"{pre_close_source}+capital_changes"
        except (AttributeError, TypeError, ValueError):
            pre_close = None
            pre_close_source = None
    ratio = None if new_stock_phase else price_limit_ratio(full_code)
    rule = "ipo_first_5_days" if new_stock_phase else price_limit_rule(full_code, name)
    status = "normal"
    if ratio is None:
        status = "no_price_limit"
        limit_up = limit_down = None
    elif pre_close is None:
        status = "missing_pre_close"
        limit_up = limit_down = None
    else:
        limit_up = round(pre_close * (1.0 + ratio / 100.0) + 1e-9, 2)
        limit_down = round(pre_close * (1.0 - ratio / 100.0) + 1e-9, 2)
    return DailyPriceLimit(
        full_code=full_code,
        trade_date=trade_date,
        name=name,
        pre_close_trade_date=pre_close_trade_date,
        pre_close=pre_close,
        limit_up_price=limit_up,
        limit_down_price=limit_down,
        limit_ratio_pct=ratio,
        limit_rule=rule,
        limit_status=("no_price_limit" if new_stock_phase else status),
        pre_close_source=pre_close_source,
    )


def is_new_stock_phase(
    ipo_date: Any | None, trade_date: Any, workdays: Any
) -> bool:
    """上市首 5 个交易日（含上市日）内返回 True；IPO 日期缺失恒 False。"""
    if ipo_date is None:
        return False
    try:
        ipo = workdays.normalize(ipo_date)
        target = workdays.normalize(trade_date)
        if target < ipo:
            return False
        listing_days = workdays.range(ipo, target)
        return 0 < len(listing_days) <= 5
    except (AttributeError, TypeError, ValueError):
        return False


def price_limit_ratio(full_code: str) -> float | None:
    if full_code.startswith("bj"):
        return 30.0
    if full_code.startswith("sh688") or (
        full_code.startswith("sz") and full_code[2:].startswith("30")
    ):
        return 20.0
    return 10.0


def price_limit_rule(full_code: str, name: str | None) -> str:
    upper = str(name or "").strip().upper()
    if full_code.startswith("bj"):
        return "bse_30pct"
    if full_code.startswith("sh688"):
        return "star_20pct"
    if full_code.startswith("sz") and full_code[2:].startswith("30"):
        return "chinext_20pct"
    if upper.startswith(("ST", "*ST", "SST", "S*ST")):
        return "st_main_10pct"
    return "main_10pct"


def build_stock_profile(
    full_code: str,
    quote: Any | None,
    security: Any | None,
    finance: Any | None,
) -> StockProfile:
    last_price = getattr(quote, "last_price", None)
    circulating = _finance_field(finance, "liu_tong_gu_ben")
    total = _finance_field(finance, "zong_gu_ben")
    volume_hand = getattr(quote, "total_hand", None)
    return StockProfile(
        full_code=full_code,
        exchange=full_code[:2],
        market_id=getattr(quote, "market_id", None) or getattr(security, "market_id", None),
        code=full_code[2:],
        name=getattr(security, "name", None),
        last_price=last_price,
        pre_close_price=getattr(quote, "pre_close_price", None),
        open_price=getattr(quote, "open_price", None),
        high_price=getattr(quote, "high_price", None),
        low_price=getattr(quote, "low_price", None),
        volume_hand=volume_hand,
        amount=getattr(quote, "amount", None),
        circulating_shares=circulating,
        total_shares=total,
        turnover_rate=turnover_rate(volume_hand, circulating),
        circulating_market_value=market_value(last_price, circulating),
        total_market_value=market_value(last_price, total),
        ipo_date=_finance_field(finance, "ipo_date"),
        updated_date=_finance_field(finance, "updated_date"),
    )


def turnover_rate(volume_hand: int | None, circulating_shares: float | None) -> float | None:
    if volume_hand is None or not circulating_shares:
        return None
    return volume_hand * 100.0 / circulating_shares * 100.0


def market_value(price: float | None, shares: float | None) -> float | None:
    if price is None or shares is None:
        return None
    return price * shares


def normalize_full_code(code: str) -> str:
    """``'600519'``→``'sh600519'``、``'000001'``→``'sz000001'``；带前缀原样返回。"""
    text = str(code).strip().lower()
    if len(text) == 6 and text.isdigit():
        if text.startswith(("92", "43", "83", "87", "88")):
            return f"bj{text}"
        if text.startswith(("6", "5", "9")):
            return f"sh{text}"
        return f"sz{text}"
    if len(text) >= 8 and text[:2] in ("sh", "sz", "bj"):
        return text
    raise ValueError(f"unrecognized code: {code!r}")


# --------------------------------------------------------------- 工具函数


def _finance_field(finance: Any | None, name: str) -> float | None:
    if finance is None:
        return None
    values = getattr(finance, "values", None)
    value = values.get(name) if isinstance(values, Mapping) else getattr(finance, name, None)
    result = _float(value)
    if result is None:
        return None
    # 0x0203 财务快照股本单位为万股（eltdx 同口径 ×10000 转股）
    if name in ("liu_tong_gu_ben", "zong_gu_ben"):
        return result * 10000.0
    return result


def _pick(row: Mapping[str, Any], *names: str) -> Any | None:
    for name in names:
        if name in row:
            return row[name]
    return None


def _topic_key(topic_id: str | None, topic_name: str | None) -> str:
    if topic_id:
        return f"id:{topic_id}"
    if topic_name:
        return f"name:{topic_name}"
    return "unknown"


def _text(value: Any | None) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _float(value: Any | None) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _full_from_snapshot(snapshot: Any) -> str:
    market_id = getattr(snapshot, "market_id", 0) or 0
    return f"{_MARKET_NAMES.get(int(market_id), 'sz')}{getattr(snapshot, 'code', '')}"


__all__ = [
    "HelperApi",
    "DailyPriceLimit",
    "DailyPriceLimitTable",
    "DailyShareCapital",
    "DailyShareCapitalTable",
    "StockProfile",
    "StockProfileTable",
    "StockTopic",
    "StockTopics",
    "build_daily_price_limit",
    "is_new_stock_phase",
    "price_limit_ratio",
    "price_limit_rule",
    "build_stock_profile",
    "turnover_rate",
    "market_value",
    "normalize_full_code",
]
