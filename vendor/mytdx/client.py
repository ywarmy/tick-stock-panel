"""高层行情客户端：一个对象封装会话 + 各命令。"""

from __future__ import annotations

import logging
import os
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from collections.abc import Iterator
from typing import Any

from . import batch as batch_module
from . import category as category_module, company as company_module, extras, corporate, equity, klines, limits, minutes, paging as paging_module, quotes, resources, security, tier4, trades
from .batch import BatchOutcome, DEFAULT_CODE_BATCH
from .frame import FrameError, Response
from .klines import KlineBar, KlinesRequest, KlineSeries
from .quotes import QuoteSnapshot
from .security import SecurityCode
from .session import TransportError, TdxSession, connect_any
from .trades import TradePage


class QuoteClient:
    """单连接行情客户端。

    :param host: 主站地址；``None`` 表示按 ``tdx_server.json`` 顺序自动选一台。
    :param session: 注入自定义会话（如 :class:`~mytdx.transport.FixtureTransport`
        或 :class:`~mytdx.transport.InMemoryTransport`），用于离线测试。
        传入后 ``host``/``port`` 被忽略。
    """

    def __init__(
        self,
        host: str | None = None,
        port: int = 7709,
        timeout: float = 8.0,
        *,
        session: Any | None = None,
    ) -> None:
        if session is not None:
            self._session = session
            self._owns_session = False
            connect = getattr(session, "connect", None)
            if callable(connect):
                connect()
        elif host is None:
            self._session = connect_any(timeout=timeout)
            self._owns_session = True
        else:
            self._session = TdxSession(host, port, timeout=timeout)
            self._session.connect()
            self._owns_session = True
        self.timeout = timeout
        # 资金流专用主站连接（0x0FFC 只在该池可用），实例内缓存复用
        self._money_flow_session: TdxSession | None = None
        self._native_pool: Any | None = None  # mytdx_native.NativePool（enable_native_pool 接入）
        self._native_pool_pending: tuple[int, float] | None = None  # 懒建意图
        self._native_pool_lock = threading.Lock()
        # 最近一次 get_snapshot 的缺失码（带前缀，自省用；不参与取数逻辑）
        self.last_snapshot_missing: list[str] = []
        self.last_finance_dropped: list = []  # 最近一次 get_finance 丢弃的脏记录
        self._money_flow_lock = threading.Lock()
        self._helpers: Any | None = None
        # 0x0547 池化自省（2026-11-09）：走池次数 / 池异常一次性回退会话次数 / 最近一次来源
        self.depth_pool_hits = 0
        self.depth_pool_fallbacks = 0
        self.last_depth_source = ""

    # ---- 会话克隆（批量并发用）----

    @property
    def host(self) -> str:
        return getattr(self._session, "host", "in-memory")

    @property
    def port(self) -> int:
        return getattr(self._session, "port", 0)

    def _clone_session(self) -> Any:
        """新建一条同参数会话。注入的自定义会话类型会被复用构造。"""
        if not self._owns_session:
            factory = getattr(self._session, "clone", None)
            if callable(factory):
                return factory()
            raise TransportError(
                f"cannot clone injected session {type(self._session).__name__}: "
                "no clone() method"
            )
        session = TdxSession(self.host, self.port, timeout=self.timeout)
        session.connect()
        return session

    def _session_request(self, msg_id: int, msg_type: int, payload: bytes) -> Any:
        """单点会话请求，连接类异常时**自动重建会话并重试一次**。

        背景（2026-10-17 面板 degraded 3h 事故）：服务器会掐空闲连接，裸
        ``TdxSession`` 被断后没有重连逻辑，bars/codes/workdays 等 session 路径
        全部永久失败（池路径不受影响，因其自带 Slot 迁移）。本方法对所有
        session 路径兜底：先原会话重连，仍失败则按排名换一台主站。
        """
        try:
            return self._session.request(msg_id, msg_type, payload)
        except (TransportError, FrameError, OSError):
            if not self._owns_session:  # 注入会话（Fixture 等）交由调用方处理
                raise
            try:
                self._session.close()
                self._session.connect()
            except Exception:
                self._close_session(self._session)
                self._session = connect_any(timeout=self.timeout)
            return self._session.request(msg_id, msg_type, payload)

    @staticmethod
    def _close_session(session: Any) -> None:
        try:
            session.close()
        except Exception:  # noqa: BLE001 — 关闭失败不应掩盖业务结果
            pass

    def _batch_harness(self, workers: int | None) -> tuple[Any, Any]:
        """返回 (session_factory, close_factory)；``workers <= 1`` 时返回 (None, None)。"""
        if workers is None or workers <= 1:
            return None, None
        return self._clone_session, self._close_session

    def close(self) -> None:
        if self._owns_session:
            self._session.close()
        self._drop_money_flow_session()
        self._native_pool = None  # Rust 池随句柄释放（Arc drop → 线程退出）

    def __enter__(self) -> "QuoteClient":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ---- 资金流专用连接管理 ----

    def _money_flow_session_for(self) -> TdxSession:
        """返回缓存的资金流专用会话（首次调用建连并握手）。"""
        if self._money_flow_session is not None:
            return self._money_flow_session
        with self._money_flow_lock:
            if self._money_flow_session is None:
                self._money_flow_session = connect_any(
                    money_flow=True, timeout=self._session.timeout
                )
            return self._money_flow_session

    def _drop_money_flow_session(self) -> None:
        """丢弃缓存连接（请求失败时调用，下次自动重连）。"""
        with self._money_flow_lock:
            session, self._money_flow_session = self._money_flow_session, None
        if session is not None:
            session.close()

    # ---- Tier 1 ----

    def get_security_count(self, market: str) -> int:
        resp = self._session_request(
            self._session._next_msg_id(0),
            security.TYPE_SECURITY_COUNT,
            security.payload_security_count(market, _today_yyyymmdd()),
        )
        return security.parse_security_count(resp.body)

    def get_security_list(self, market: str, start: int = 0, limit: int = 1600) -> list[SecurityCode]:
        resp = self._session_request(
            self._session._next_msg_id(0),
            security.TYPE_SECURITY_LIST,
            security.payload_security_list(market, start, limit),
        )
        items = security.parse_security_list_payload(resp.body, market)
        for item in items:
            quotes.register_security_decimal(f"{market}{item.code}", item.decimal)
        return items

    # ---- 自动翻页（见 paging 模块）----

    def iter_security_codes(self, market: str, *, page_size: int = 1600) -> Iterator[SecurityCode]:
        """惰性遍历一个市场的全部证券（``0x044D`` 自动翻页）。"""
        return paging_module.iter_security_codes(self, market, page_size=page_size)

    def get_all_security_codes(self, markets: Any = None, *, page_size: int = 1600) -> list[SecurityCode]:
        """一次拿全多个市场（默认沪深京）的代码表。

        实测沪深京合计约 1.1 万条，需 7~8 次请求（``page_size=1600``）。
        顺带完成价格精度注册，后续行情换算不再依赖启发式。
        """
        return paging_module.all_security_codes(self, markets, page_size=page_size)

    def get_all_a_shares(self, markets: Any = None) -> list[str]:
        """全市场 **A 股**代码（不含 B 股），含创业板/科创板/北交所。

        实测约 5,581 只（2026-10）。可直接喂给 ``batch_*``。
        """
        return paging_module.all_a_shares(self, markets)

    def get_all_stocks(self, markets: Any = None) -> list[str]:
        """A 股 + B 股（与上游 ``all_stocks`` 语义一致）。"""
        return paging_module.all_stocks(self, markets)

    def get_all_etfs(self, markets: Any = None) -> list[str]:
        """全市场 ETF 代码。"""
        return paging_module.all_etfs(self, markets)

    def get_all_indices(self, markets: Any = None) -> list[str]:
        """全市场指数代码。"""
        return paging_module.all_indices(self, markets)

    def get_klines(
        self,
        code: str,
        period: str = "day",
        start: int = 0,
        count: int = 420,
        kind: str = "auto",
        adjust: int = 0,
    ) -> KlineSeries:
        """周期线（``0x052D``）。

        :param kind: ``"auto"``（按代码推断）/ ``"stock"`` / ``"index"``。
            指数 K 线每条记录多 4 字节（上涨/下跌家数），判错会让整段日期漂移。
        :param adjust: ``0`` 不复权 / ``1`` 前复权 / ``2`` 后复权（随请求发出，
            服务端计算并回显 ``adjust_mode_raw``；涨跌停昨收必须用 ``0``）。
        """
        req = KlinesRequest(code=code, period=period, start=start, count=count, kind=kind, adjust=adjust)
        resp = self._session_request(
            self._session._next_msg_id(0), klines.TYPE_KLINES, req.payload()
        )
        return klines.parse_klines_payload(resp.body, req)

    def iter_klines(self, code: str, period: str = "day", *, kind: str = "auto",
                    page_size: int = 800, max_bars: int | None = None) -> Iterator[KlineBar]:
        """惰性遍历该证券该周期的全部 K 线，**时间升序**。"""
        return paging_module.iter_klines(
            self, code, period, kind=kind, page_size=page_size, max_bars=max_bars
        )

    def get_all_klines(self, code: str, period: str = "day", *, kind: str = "auto",
                       page_size: int = 800, max_bars: int | None = None) -> KlineSeries:
        """一次拿全可用 K 线（时间升序）。

        不再需要手写翻页循环 —— 服务端超上限会截断但不报错，本方法用
        ``len(bars) < page_size`` 判断结束。``max_bars`` 只保留**最近** N 根。
        """
        return paging_module.all_klines(
            self, code, period, kind=kind, page_size=page_size, max_bars=max_bars
        )

    def enable_native_pool(self, pool_size: int = 8, timeout: float = 8.0) -> bool:
        """开启 Rust 原生连接池热路径（mytdx_native.NativePool），**懒建**。

        - 仅记录意图与参数，**池在第一次 get_snapshot / get_depth 调用时才真正建连**
          （v0.5.7：短命 cron 多数只拉 K线/日历，从不碰快照——初始化即建池
          意味着每轮白付 8 连接 + ~0.6s；懒建后这类进程零开销）。
        - 仅当 ``mytdx_native`` 可导入且本 client **拥有默认会话**（非 Fixture/
          InMemory 自定义 transport）时生效，返回 True；否则返回 False（调用方
          无需分支，走原路径）。
        - 候选主站取 ``tdx_server.json`` 全表（按 hosts 排名缓存排序），slot→host
          均摊、30s 心跳、单主机宕机由 Slot 迁移下一候选。
        - 快照请求经池发出后**仍用同一套 parse_snapshots_payload 解析**，字段与
          纯 Python 路径逐值一致；任何异常自动回退会话路径（池保留重试）。
        - ``close()`` 时随 client 一并释放。
        """
        if self._native_pool is not None:
            return True
        if not self._owns_session:  # FixtureTransport / InMemory 离线路径不走网络池
            return False
        try:
            from mytdx_native import NativePool  # 独立 wheel，缺省不装
        except ImportError:
            return False
        hosts = [f"{self._session.host}:{self._session.port}"]
        if hosts[0].startswith(("127.", "0.0")):  # 本地 mock 会话不进池
            return False
        self._native_pool_pending = (pool_size, timeout)
        return True

    def _ensure_native_pool(self) -> bool:
        """懒建池：仅在 _native_pool_pending 就绪且尚未建时执行一次。"""
        if self._native_pool is not None or self._native_pool_pending is None:
            return self._native_pool is not None
        with self._native_pool_lock:
            if self._native_pool is not None:  # 双检：并发首调只建一次
                return True
            from mytdx_native import NativePool

            pool_size, timeout = self._native_pool_pending
            try:
                from .session import load_servers

                hosts = [f"{h}:{p}" for h, p in load_servers(False)]
            except Exception:
                hosts = [f"{self._session.host}:{self._session.port}"]
            try:
                self._native_pool = NativePool(hosts, pool_size, timeout=timeout)
                return True
            except Exception:
                self._native_pool = None
                self._native_pool_pending = None  # 建池失败不再反复重试
                return False

    def get_snapshot(
        self,
        codes: list[str],
        *,
        on_missing: str = "raise",
        return_missing: bool = False,
    ) -> list[QuoteSnapshot] | tuple[list[QuoteSnapshot], list[str]]:
        """批量快照（``0x054C``）。

        ``on_missing``:
          - ``"raise"``（默认）——有代码未返回数据时抛 :class:`MissingCodesError`，
            ``e.missing_codes`` 是带前缀全码清单；
          - ``"skip"``——只返回拿到的部分。

        ``return_missing=True`` 时返回 ``(snapshots, missing_codes)``（隐式 skip）。
        需要「缺了谁」而不是整批失败时用这个：上层可只对 ``missing_codes`` 降级，
        不必重拉整批。
        """
        from .quotes import MAX_SNAPSHOT_COUNT, QUOTE_LIST_PREFIX

        if len(codes) > MAX_SNAPSHOT_COUNT:
            raise ValueError(
                f"get_snapshot 单次最多 {MAX_SNAPSHOT_COUNT} 只代码（服务端对超限请求"
                f"静默截断到 {MAX_SNAPSHOT_COUNT}，不报错），got {len(codes)}"
                "——请改用 get_snapshot_batch() 自动分片"
            )

        pairs = [(quotes.MARKET_ID[c[:2]], c[2:]) for c in codes]
        payload = QUOTE_LIST_PREFIX + len(codes).to_bytes(2, "little")
        for market_id, number in pairs:
            payload += bytes([market_id]) + number.encode()

        # Rust 池热路径：懒建（首调真建连），可用即走（异常 → 一次性回退会话路径）
        if self._native_pool is None and self._ensure_native_pool():
            _log = logging.getLogger(__name__).debug
            _log("NativePool 懒建完成（首次 get_snapshot）")
        snaps: list[QuoteSnapshot] | None = None
        missing: list[str] = []
        if self._native_pool is not None:
            try:
                _mid, body = self._native_pool.execute(
                    quotes.TYPE_SNAPSHOTS, payload, 0
                )
                snaps, missing = quotes.parse_snapshots_payload_ex(bytes(body), pairs)
            except Exception:
                # 池异常不外溢：本次降级到会话路径，池保留（Slot 自带重连迁移）
                snaps = None

        if snaps is None:
            resp = self._session_request(
                self._session._next_msg_id(0), quotes.TYPE_SNAPSHOTS, payload
            )
            snaps, missing = quotes.parse_snapshots_payload_ex(resp.body, pairs)

        missing_full = [
            {0: "sz", 1: "sh", 2: "bj"}.get(m, "sz") + n
            for m, n in pairs
            if n in missing
        ]
        self.last_snapshot_missing = missing_full  # 自省用（不参与取数逻辑）
        if missing_full and on_missing != "skip" and not return_missing:
            from .exceptions import MissingCodesError

            raise MissingCodesError(missing_full)
        if return_missing:
            return snaps, missing_full
        return snaps


    # ---- Tier 2 ----

    def get_minutes_today(self, code: str) -> MinuteSeries:
        resp = self._session_request(
            self._session._next_msg_id(0),
            minutes.TYPE_TODAY_INTRADAY,
            minutes.payload_today_intraday(code),
        )
        return minutes.parse_today_intraday_payload(resp.body, code)

    def get_ticks_today(self, code: str, start: int = 0, count: int = 1800) -> TradePage:
        resp = self._session_request(
            self._session._next_msg_id(0),
            trades.TYPE_TODAY_TICKS,
            trades.payload_today_ticks(code, start, count),
        )
        return trades.parse_today_ticks_payload(resp.body, code, start, count)



    # ---- Tier 3 ----

    def get_capital_changes(self, codes: list[str]) -> list[CapitalChangeBlock]:
        resp = self._session_request(
            self._session._next_msg_id(0),
            corporate.TYPE_CAPITAL_CHANGES,
            corporate.payload_code_batch(codes),
        )
        return corporate.parse_capital_changes_payload(resp.body)

    def get_adjustment_factors(self, code: str, anchor_date: Any = None, *, start_date: Any = None) -> AdjustmentFactorResponse:
        """本地复权系数（``0x000F`` 权息事件在本地复合）。

        返回 :class:`~mytdx.equity.AdjustmentFactorResponse`，每个除权事件日期
        一行 ``(qfq_scale, qfq_offset, hfq_scale, hfq_offset)``。

        复权是仿射变换而非纯比例::

            adjusted = round(raw * scale + offset, 2)

        .. warning::
           **重建一段完整 K 线时必须传 ``start_date=第一根K线的日期``**。
           不传表示使用全部权息事件，早于该 K 线的上市前事件也会进入累计基准，
           造成显著偏差。
        """
        blocks = self.get_capital_changes([code])
        if not blocks:
            raise TransportError(f"no capital-change block returned for {code}")
        return equity.build_adjustment_factors(
            blocks[0], anchor_date=anchor_date, start_date=start_date
        )

    def get_adjustment_factors_for(
        self,
        code: str,
        *,
        period: str = "day",
        kind: str = "auto",
        max_bars: int | None = None,
    ) -> AdjustmentFactorResponse:
        """**推荐入口**：自动取全历史 K 线的首末日期，保证与服务端复权口径一致。

        锚点规则（踩过坑，务必理解）：

        ========== ======================== ==============================
        复权模式   服务端锚点                要匹配服务端应传
        ========== ======================== ==============================
        前复权      请求区间的**最后一天**    ``anchor_date=末根日期``
        后复权      服务端**全历史首日**      ``start_date=首根日期``
        ========== ======================== ==============================

        ``start_date`` 不是「请求窗口首日」而是「该证券上市后第一根 K 线日期」。
        像 ``sz000001`` 有一条 1990-03-01 的**上市前**权息记录（该股 1991-04-03
        才上市），不排除它后复权会整体偏 1.1 倍。

        本方法直接读全历史 K 线来定这两个日期，所以不会踩坑；需要手工控制时
        再用 :meth:`get_adjustment_factors`。
        """
        series = self.get_all_klines(code, period, kind=kind, max_bars=max_bars)
        if not series.bars:
            raise TransportError(f"no kline data for {code}; cannot anchor factors")
        first = series.bars[0].time[:3]
        last = series.bars[-1].time[:3]
        factors = self.get_adjustment_factors(
            code, anchor_date=last, start_date=first
        )
        factors.series_first_date = first
        factors.series_last_date = last
        return factors

    @property
    def helpers(self) -> "Any":
        """组合层 helpers（惰性创建，详见 :mod:`mytdx.helpers`）。"""
        if self._helpers is None:
            from .helpers import HelperApi

            self._helpers = HelperApi(self)
        return self._helpers

    def get_finance(
        self,
        codes: list[str],
        *,
        on_missing: str = "skip",
        return_dropped: bool = False,
    ) -> list[FinanceRecord] | tuple[list[FinanceRecord], list]:
        """批量财务（``0x0010``），**只保留请求集合内的干净记录**（ELTDX 3.3.2 同款语义）。

        脏记录（NUL 占位代码 / 非 ASCII / 非数字代码 / 非法市场 id / 请求外记录 /
        重复记录）一律丢弃——脏的 ``liu_tong_gu_ben`` 会静默污染换手率、市值类计算。

        ``on_missing``：``"skip"``（默认）返回拿到的部分；``"raise"`` 时若有请求代码
        没拿到记录，抛 :class:`MissingCodesError`（``e.missing_codes`` 为全码清单）。
        ``return_dropped=True`` → 额外返回被丢弃记录清单（排障用）。
        """
        resp = self._session_request(
            self._session._next_msg_id(0),
            corporate.TYPE_FINANCE_BATCH,
            corporate.payload_code_batch(codes),
        )
        records, dropped = corporate.parse_finance_batch_payload(
            resp.body, codes, return_dropped=True
        )
        got = {f"{r.market_id}:{r.code}" for r in records}
        missing = [c for c in codes if f"{self._finance_market(c)}:{c[-6:]}" not in got]
        self.last_finance_dropped = dropped
        if missing and on_missing != "skip":
            from .exceptions import MissingCodesError

            raise MissingCodesError(missing, what="finance")
        if return_dropped:
            return records, dropped
        return records

    @staticmethod
    def _finance_market(code: str) -> int:
        return {"sh": 1, "sz": 0, "bj": 2}.get(code[:2].lower(), -1)


    def get_special_limits(self, start: int = 0) -> SpecialLimitPage:
        resp = self._session_request(
            self._session._next_msg_id(0),
            limits.TYPE_SPECIAL_LIMITS,
            limits.payload_special_limits(start),
        )
        return limits.parse_special_limits_payload(resp.body, start)

    # ---- Tier 4 ----

    def get_money_flow(self, code: str) -> list[tuple[int, str, list[MoneyFlowRecord]]]:
        """资金流必须走专用主站（money_flow_servers.json）。

        专用连接在客户端实例内缓存复用；请求失败时丢弃缓存，下次调用自动重连。
        """
        session = self._money_flow_session_for()
        seq = session._next_msg_id(0) & 0xFF or 1
        wire_id = tier4.money_flow_wire_msg_id(seq)
        try:
            resp = session.request(
                wire_id, tier4.TYPE_MONEY_FLOW, tier4.payload_money_flow(code)
            )
        except (OSError, FrameError, TransportError):
            self._drop_money_flow_session()
            raise
        return tier4.parse_money_flow_payload(resp.body)

    # ---- 扩展：分类/旧版行情、退市K线、竞价、分时历史/副图/走势图、
    #      五档刷新、历史分时、服务器文件、K线复权 ----

    def list_by_category(
        self,
        category: str | int = "沪深A股",
        sort_by: str | int | None = None,
        start: int = 0,
        count: int = 80,
        ascending: bool = True,
    ) -> CategoryQuotePage:
        """分类行情列表，对应 0x054B。"""
        cat = _category_id(category)
        sort_type = _sort_id(sort_by)
        payload = category_module.payload_category_quotes(
            cat, sort_type, start, count, 0 if ascending else 1
        )
        resp = self._session_request(
            self._session._next_msg_id(0), category_module.TYPE_CATEGORY_QUOTES, payload
        )
        return self._parse_category_response(resp.body, cat, sort_type, start, count)

    def _parse_category_response(self, body: bytes, cat: int, sort_type: int, start: int, count: int) -> CategoryQuotePage:
        if len(body) < 4:
            raise ValueError("invalid category quotes payload")
        n = int.from_bytes(body[2:4], "little")
        records = []
        offset = 4
        for _ in range(n):
            rec, offset = category_module._parse_category_record(body, offset)
            records.append(rec)
        return category_module.CategoryQuotePage(
            category=cat, sort_type=sort_type, start=start, request_count=count, records=records
        )

    def quotes_legacy(self, codes: list[str]) -> list[dict]:
        """旧版批量行情，对应 0x053E。"""
        resp = self._session_request(
            self._session._next_msg_id(0),
            category_module.TYPE_LEGACY_QUOTES,
            category_module.payload_legacy_quotes(codes),
        )
        return category_module.parse_legacy_quotes_payload(resp.body, codes)

    def get_depth(
        self,
        codes: list[str],
        cursors: dict[str, int] | None = None,
        *,
        use_pool: bool | None = None,
    ) -> list[QuoteRefreshRecord]:
        """五档刷新，对应 0x0547。cursors 缺省全 0。

        单次最多 100 只代码（服务端对超限请求静默截断），超限抛 ``ValueError``。

        **连接池热路径（2026-11-09）**：开启 ``enable_native_pool()`` 后，本条请求
        与 ``get_snapshot`` 共用同一个 Rust 连接池（多主站、keep-alive 心跳、单机宕机
        Slot 自迁移），不再占用 Python 单会话 —— 池异常按次回退会话路径（不外溢）。

        语义不变：payload/解析与纯 Python 路径完全相同；cursor 是**逐码水位**
        （由调用方持有的 update_time），跨连接发送不改变语义。
        ``use_pool=None`` 时读环境变量 ``MYTDX_DEPTH_POOL``（``0`` 关闭池路径）。
        """
        from .tier4 import MAX_DEPTH_CODES

        if len(codes) > MAX_DEPTH_CODES:
            raise ValueError(
                f"get_depth 单次最多 {MAX_DEPTH_CODES} 只代码（0x0547 服务端静默截断，"
                f"不报错），got {len(codes)}"
            )
        cursors = cursors or {}
        items = [(c, cursors.get(c, 0)) for c in codes]
        payload = tier4.payload_refresh_stream(items)

        if use_pool is None:
            use_pool = os.environ.get("MYTDX_DEPTH_POOL", "1") != "0"
        if use_pool:
            if self._native_pool is None:
                self._ensure_native_pool()   # 懒建：首次（快照或增量）调用才真建连
            if self._native_pool is not None:
                try:
                    _mid, body = self._native_pool.execute(
                        tier4.TYPE_REFRESH_STREAM, payload, 0
                    )
                    recs = tier4.parse_refresh_stream_payload(bytes(body), codes)
                    self.depth_pool_hits += 1
                    self.last_depth_source = "pool"
                    return recs
                except Exception:
                    # 池异常不外溢：本次回退会话路径，池保留（Slot 自带重连迁移）
                    self.depth_pool_fallbacks += 1

        resp = self._session_request(
            self._session._next_msg_id(0),
            tier4.TYPE_REFRESH_STREAM,
            payload,
        )
        self.last_depth_source = "session"
        return tier4.parse_refresh_stream_payload(resp.body, codes)

    def get_delisted_klines(self, code: str, start: int = 0, count: int = 800) -> list[DelistedBar]:
        """退市股日线，对应 0x052B。单页最多 800 根，超限抛 ``ValueError``。"""
        if not 1 <= count <= 800:
            raise ValueError(
                f"get_delisted_klines 单页 count 必须在 1..800（0x052B 服务端静默截断，"
                f"不报错），got {count}"
            )
        payload = (
            quotes.MARKET_ID.get(code[:2], 0).to_bytes(2, "little")
            + code[-6:].encode()
            + start.to_bytes(2, "little")
            + count.to_bytes(2, "little")
        )
        resp = self._session_request(
            self._session._next_msg_id(0), 0x052B, payload
        )
        return extras.parse_delisted_klines_payload(resp.body)

    def get_auction_series(self, code: str, trading_date: int | None = None) -> list[dict]:
        """集合竞价过程，对应 0x056A。"""
        payload = (
            bytes([quotes.MARKET_ID[code[:2]], 0])
            + code[2:].encode()
            + (trading_date or 0).to_bytes(4, "little")
            + (3).to_bytes(4, "little")  # DEFAULT_AUCTION_SELECTOR
            + (0).to_bytes(4, "little")
            + (0).to_bytes(4, "little")
            + (500).to_bytes(4, "little")
        )
        resp = self._session_request(
            self._session._next_msg_id(0), 0x056A, payload
        )
        return self._parse_auction_series(resp.body)

    @staticmethod
    def _parse_auction_series(body: bytes) -> list[dict]:
        import struct

        count = int.from_bytes(body[:2], "little")
        points = []
        for i in range(count):
            rec = body[2 + i * 16 : 2 + (i + 1) * 16]
            minute = int.from_bytes(rec[0:2], "little")
            price = struct.unpack("<f", rec[2:6])[0]
            matched = int.from_bytes(rec[6:10], "little")
            unmatched = int.from_bytes(rec[10:14], "little", signed=True)
            second = rec[15]
            points.append(
                {
                    "minute_of_day": minute,
                    "time": f"{minute // 60:02d}:{minute % 60:02d}:{second:02d}",
                    "price": price,
                    "matched_volume": matched,
                    "unmatched_signed": unmatched,
                }
            )
        return points

    def get_minutes_history(self, code: str, trading_date: Any) -> MinuteSeries:
        """历史分时，对应 0x0FB4。trading_date: date 对象或 yyyymmdd int。"""
        raw = _date_to_raw(trading_date)
        resp = self._session_request(
            self._session._next_msg_id(0),
            minutes.TYPE_HISTORICAL_INTRADAY,
            minutes.payload_historical_intraday(code, raw),
        )
        return minutes.parse_historical_intraday_payload(
            resp.body, code, _raw_to_date(raw)
        )

    def get_minutes_recent(self, code: str, date_selector_raw: int) -> MinuteSeries:
        """近期历史分时，对应 0x0FEB。"""
        resp = self._session_request(
            self._session._next_msg_id(0),
            minutes.TYPE_RECENT_INTRADAY,
            minutes.payload_recent_intraday(code, date_selector_raw),
        )
        return minutes.parse_recent_intraday_payload(
            resp.body, code, _raw_to_date(date_selector_raw)
        )

    def get_minutes_aux(self, code: str, kind: int = 0) -> list:
        """分时副图（买卖力道 0x00 / 成交对比 0x0B），对应 0x051B。"""
        payload = (
            quotes.MARKET_ID[code[:2]].to_bytes(2, "little")
            + code[2:].encode()
            + b"\x00" * 19
            + bytes([kind])
        )
        resp = self._session_request(
            self._session._next_msg_id(0), 0x051B, payload
        )
        return extras.parse_intraday_aux_payload(resp.body, kind)

    def get_sparkline(self, code: str, selector: int = 1, window: int = 20) -> SparklineSeries:
        """小走势图，对应 0x0FD1。"""
        payload = (
            bytes([quotes.MARKET_ID[code[:2]], 0])
            + code[2:].encode()
            + b"\x00" * 16
            + bytes([selector, 0])
            + window.to_bytes(2, "little")
            + (0).to_bytes(4, "little")
            + b"\x00" * 5
        )
        resp = self._session_request(
            self._session._next_msg_id(0), 0x0FD1, payload
        )
        return extras.parse_sparkline_payload(resp.body)

    def get_ticks_history(self, code: str, trading_date: Any, start: int = 0, count: int = 1800) -> TradePage:
        """历史逐笔，对应 0x0FC6。trading_date: date 对象或 yyyymmdd int。"""
        raw = _date_to_raw(trading_date)
        resp = self._session_request(
            self._session._next_msg_id(0),
            trades.TYPE_HISTORICAL_TICKS,
            trades.payload_historical_ticks(code, raw, start, count),
        )
        return trades.parse_historical_ticks_payload(
            resp.body, code, start, count, _raw_to_date(raw)
        )

    def iter_tick_pages(self, code: str, trading_date: Any = None, *,
                        page_size: int = 1800, max_pages: int | None = None) -> Iterator[TradePage]:
        """惰性逐页拉取逐笔。``trading_date=None`` 表示当日。"""
        return paging_module.iter_tick_pages(
            self, code, trading_date, page_size=page_size, max_pages=max_pages
        )

    def get_all_ticks_today(self, code: str, *, page_size: int = 1800,
                            max_pages: int | None = None) -> TradePage:
        """一次拿全**当日**全部逐笔（时间升序）。"""
        return paging_module.all_ticks(
            self, code, None, page_size=page_size, max_pages=max_pages
        )

    def get_all_ticks_history(self, code: str, trading_date: Any, *,
                              page_size: int = 1800,
                              max_pages: int | None = None) -> TradePage:
        """一次拿全**指定交易日**全部逐笔（时间升序）。"""
        return paging_module.all_ticks(
            self, code, trading_date, page_size=page_size, max_pages=max_pages
        )

    def read_file_chunk(self, path: str, offset: int = 0, size: int = 30000) -> FileContentChunk:
        """服务器文件块，对应 0x06B9。"""
        resp = self._session_request(
            self._session._next_msg_id(0),
            resources.TYPE_FILE_CONTENT,
            resources.payload_file_content(path, offset, size),
        )
        return resources.parse_file_content_payload(resp.body)

    def download_file(self, path: str, chunk_size: int = 30000, max_bytes: int | None = None) -> bytes:
        """循环 0x06B9 下载完整服务器文件。"""
        chunks = []
        offset = 0
        total = 0
        while True:
            chunk = self.read_file_chunk(path, offset, chunk_size)
            if chunk.chunk_len == 0:
                break
            chunks.append(chunk.content)
            offset += chunk.chunk_len
            total += chunk.chunk_len
            if max_bytes is not None and total >= max_bytes:
                break
        data = b"".join(chunks)
        if max_bytes is not None:
            data = data[:max_bytes]
        return data

    def get_klines_adjusted(
        self, code: str, period: str = "day", start: int = 0, count: int = 800,
        adjust: int = 1, anchor_date_raw: int = 0, kind: str = "auto",
    ) -> KlineSeries:
        """服务端复权 K 线。adjust: 1=前复权 2=后复权 3=定点前复权。"""
        req = KlinesRequest(
            code=code, period=period, start=start, count=count,
            adjust=adjust, anchor_date_raw=anchor_date_raw, kind=kind,
        )
        resp = self._session_request(
            self._session._next_msg_id(0), klines.TYPE_KLINES, req.payload()
        )
        return klines.parse_klines_payload(resp.body, req)

    # ---- 公司信息 / 板块元信息（PR#20 协议）----

    def company_info_categories(self, code: str) -> list[CompanyInfoCategory]:
        """F10 公司信息目录，对应 0x02CF。code: 6 位或带市场前缀。"""
        market = code[:2] if len(code) == 8 else ("sz" if code[0] in "0123" else "sh" if code[0] in "69" else "bj")
        resp = self._session_request(
            self._session._next_msg_id(0),
            company_module.TYPE_COMPANY_INFO_CATEGORY,
            company_module.payload_company_info_category(market, code),
        )
        return company_module.parse_company_info_category_payload(resp.body)

    def company_info_content(
        self, code: str, filename: str, offset: int = 0, length: int = 4096
    ) -> str:
        """F10 公司信息正文，对应 0x02D0。"""
        market = code[:2] if len(code) == 8 else ("sz" if code[0] in "0123" else "sh" if code[0] in "69" else "bj")
        resp = self._session_request(
            self._session._next_msg_id(0),
            company_module.TYPE_COMPANY_INFO_CONTENT,
            company_module.payload_company_info_content(market, code, filename, offset, length),
        )
        return company_module.parse_company_info_content_payload(resp.body)

    def get_block_meta(self, filename: str) -> BlockMeta:
        """板块文件元信息（size + md5），对应 0x02C5。"""
        resp = self._session_request(
            self._session._next_msg_id(0),
            company_module.TYPE_BLOCK_META,
            company_module.payload_block_meta(filename),
        )
        return company_module.parse_block_meta_payload(resp.body)

    def get_money_flow_with_failover(self, code: str) -> list[tuple[int, str, list[MoneyFlowRecord]]] | None:
        """资金流空数据故障转移：逐台专用主站探测，全空返回 None（PR#20 语义）。

        首台复用缓存的专用连接；其余按 money_flow_servers.json 顺序逐台尝试。
        """
        from .session import load_servers
        from .hosts import rank_hosts_from_cache

        blocks = self.get_money_flow(code)
        if any(rec.total_amount for _, _, recs in blocks for rec in recs):
            return blocks
        # 首台空：按排名试其余主机，拿到非空即返回
        servers = load_servers(True)
        ranked_strs = rank_hosts_from_cache([f"{h}:{p}" for h, p in servers])
        lookup = {f"{h}:{p}": (h, p) for h, p in servers}
        for host, port in (lookup[s] for s in ranked_strs if s in lookup):
            try:
                alt = TdxSession(host, port, timeout=self._session.timeout)
                alt.connect()
            except (OSError, FrameError, TransportError):
                continue
            try:
                seq = alt._next_msg_id(0) & 0xFF or 1
                r2 = alt.request(
                    tier4.money_flow_wire_msg_id(seq),
                    tier4.TYPE_MONEY_FLOW,
                    tier4.payload_money_flow(code),
                )
                b2 = tier4.parse_money_flow_payload(r2.body)
                if any(rec.total_amount for _, _, recs in b2 for rec in recs):
                    return b2
            except (OSError, FrameError, TransportError, ValueError):
                continue
            finally:
                alt.close()
        return None


    # ---- 批量（分片 + 多会话并发 + 逐项错误收集）----
    #
    # 所有 batch_* 返回 BatchOutcome[str, T]，键为带市场前缀的代码（如 sz000001）。
    # 单项失败不丢整批结果；整块失败会二分重试把坏代码隔离出来。
    # workers > 1 时每个 worker 独占一条连接（7709 单连接串行，并发只能靠多连接）。

    def _market_of(self, code: str) -> tuple[str, str]:
        """``sz000001`` -> ``("sz", "000001")``；纯 6 位按首位推断市场。"""
        if len(code) == 8 and code[:2] in quotes.MARKET_ID:
            return code[:2], code[2:]
        if code.startswith(("6", "9", "5")):
            return "sh", code
        if code.startswith(("4", "8")):
            return "bj", code
        return "sz", code

    def _full_code(self, market_id: int, number: str) -> str:
        prefix = {v: k for k, v in quotes.MARKET_ID.items()}.get(market_id, "sz")
        return f"{prefix}{number}"

    def _snapshot_with_missing(
        self, session: Any, codes: list[str]
    ) -> tuple[list[QuoteSnapshot], list[str]]:
        """``0x054C`` 单次快照（≤80 只），**缺码不抛错**。

        返回 ``(snapshots, missing_full_codes)``：缺码是数据级信息（停牌/退市/服务端丢尾码），
        批量场景应按 code 记 error 而不是抛异常 —— 抛异常会让 split_on_error 二分重试，
        1,600 只实测从 20 次请求膨胀到 110 次（5.5× 放大、慢 5 倍）。
        """
        from .quotes import QUOTE_LIST_PREFIX

        pairs = [self._market_of(c) for c in codes]
        payload = QUOTE_LIST_PREFIX + len(codes).to_bytes(2, "little")
        for prefix, number in pairs:
            payload += bytes([quotes.MARKET_ID[prefix]]) + number.encode()
        resp = session.request(
            session._next_msg_id(0), quotes.TYPE_SNAPSHOTS, payload
        )
        snaps, missing = quotes.parse_snapshots_payload_ex(
            resp.body, [(quotes.MARKET_ID[p], n) for p, n in pairs]
        )
        missing_full = [f"{p}{n}" for p, n in pairs if n in missing]
        return snaps, missing_full

    def _snapshot_with(self, session: Any, codes: list[str]) -> list[QuoteSnapshot]:
        snaps, missing = self._snapshot_with_missing(session, codes)
        if missing:
            # 单次语义：调用方明确要「整批要么全成功要么报错」时保留抛错行为
            # （批量场景请用 get_snapshot_batch / _snapshot_with_missing）
            from .exceptions import MissingCodesError

            raise MissingCodesError(missing)
        return snaps


    def _klines_with(
        self, session: Any, code: str, period: str, start: int, count: int, kind: str = "auto"
    ) -> KlineSeries:
        req = KlinesRequest(
            code=code, period=period, start=start, count=count, kind=kind
        )
        resp = session.request(session._next_msg_id(0), klines.TYPE_KLINES, req.payload())
        return klines.parse_klines_payload(resp.body, req)

    def _ticks_today_with(self, session: Any, code: str, start: int, count: int) -> TradePage:
        resp = session.request(
            session._next_msg_id(0),
            trades.TYPE_TODAY_TICKS,
            trades.payload_today_ticks(code, start, count),
        )
        return trades.parse_today_ticks_payload(resp.body, code, start, count)

    def _ticks_history_with(self, session: Any, code: str, raw_date: int, start: int, count: int) -> TradePage:
        resp = session.request(
            session._next_msg_id(0),
            trades.TYPE_HISTORICAL_TICKS,
            trades.payload_historical_ticks(code, raw_date, start, count),
        )
        return trades.parse_historical_ticks_payload(
            resp.body, code, start, count, _raw_to_date(raw_date)
        )

    def _minutes_today_with(self, session: Any, code: str) -> MinuteSeries:
        resp = session.request(
            session._next_msg_id(0),
            minutes.TYPE_TODAY_INTRADAY,
            minutes.payload_today_intraday(code),
        )
        return minutes.parse_today_intraday_payload(resp.body, code)

    def _finance_with(self, session: Any, codes: list[str]) -> list[FinanceRecord]:
        resp = session.request(
            session._next_msg_id(0),
            corporate.TYPE_FINANCE_BATCH,
            corporate.payload_code_batch(codes),
        )
        return corporate.parse_finance_batch_payload(resp.body)

    def _capital_changes_with(self, session: Any, codes: list[str]) -> list[CapitalChangeBlock]:
        resp = session.request(
            session._next_msg_id(0),
            corporate.TYPE_CAPITAL_CHANGES,
            corporate.payload_code_batch(codes),
        )
        return corporate.parse_capital_changes_payload(resp.body)

    def get_snapshot_batch(
        self,
        codes: list[str],
        *,
        batch_size: int = batch_module.DEFAULT_SNAPSHOT_BATCH,
        workers: int = 1,
        on_error: str = "collect",
        split_on_error: bool = True,
    ) -> BatchOutcome:
        """批量快照（``0x054C``）。每请求 ``batch_size`` 个代码，``workers`` 条连接并行。

        ``0x054C`` 服务端单次上限 80 只，超限**静默截断**；``batch_size``
        超过 80 会被前置拦截（改大请走 ``workers`` 并发，不是加大分片）。

        与通用 :func:`batch.run_batches` 的两处关键差异（实测 1,600 只 2.4s → 0.48s）:

        1. **缺码不抛异常**：停牌/退市/服务端丢尾码按 code 记 ``errors``，
           不再触发 ``split_on_error`` 二分重试（以前 20 次请求会膨胀到 110 次，慢 5 倍）。
        2. **多 worker 真并行**：``run_batches`` 在 worker 里用全局 ``with lock`` 把请求串行化，
           导致 ``workers=8/16/24`` 完全等价、池里 8 条连接只用 1 条。本实现每 worker 独占会话。
        """
        from .exceptions import MissingCodesError, ProtocolError, TransportError
        from .quotes import MAX_SNAPSHOT_COUNT

        if batch_size > MAX_SNAPSHOT_COUNT:
            raise ValueError(
                f"get_snapshot_batch 每请求最多 {MAX_SNAPSHOT_COUNT} 只代码（0x054C"
                f" 服务端静默截断上限），got batch_size={batch_size}"
                "——需要更高吞吐请调大 workers 并发"
            )
        items = self._dedupe(codes)
        keys = [self._normalize_key(c) for c in items]
        outcome: BatchOutcome = BatchOutcome(order=keys)
        if not items:
            return outcome

        def one(chunk: list[str], names: list[str], session: Any = None) -> None:
            sess = session if session is not None else self._session
            try:
                snaps, missing = self._snapshot_with_missing(sess, chunk)
            except Exception as exc:  # noqa: BLE001
                if on_error == "raise":
                    raise
                # 连接类异常（服务端断连/超时）**不二分**：连接已死，二分只会把
                # 一次失败放大成 2N 次请求（实测 80 只块级联出 1,600+ 条错误、
                # 并且加速服务端封连接）。整块记错，交给调用方决定是否重试。
                if isinstance(exc, TransportError) and not isinstance(
                    exc, (MissingCodesError, ProtocolError)
                ):
                    for name in names:
                        outcome.errors[name] = exc
                    return
                if split_on_error and len(chunk) > 1:
                    mid = len(chunk) // 2
                    one(chunk[:mid], names[:mid], session)
                    one(chunk[mid:], names[mid:], session)
                    return
                for name in names:
                    outcome.errors[name] = exc
                return
            by_key = {
                self._normalize_key(self._full_code(s.market_id, s.code)): s for s in snaps
            }
            missing_set = set(missing)
            for name in names:
                snap = by_key.get(name)
                if snap is not None:
                    outcome.results[name] = snap
                elif name in missing_set:
                    outcome.errors[name] = MissingCodesError([name])
                else:
                    outcome.errors[name] = TransportError(
                        f"response missing record for {name}"
                    )

        chunks = list(batch_module.chunked(items, batch_size))
        chunk_keys = list(batch_module.chunked(keys, batch_size))
        effective = max(1, min(workers, len(chunks)))
        factory, closer = self._batch_harness(effective)
        if effective == 1 or factory is None or closer is None:
            for chunk, names in zip(chunks, chunk_keys):
                one(chunk, names)
            return outcome

        buckets = [
            list(zip(chunks[i::effective], chunk_keys[i::effective]))
            for i in range(effective)
        ]

        def worker(bucket: list[tuple[list[str], list[str]]]) -> None:
            if not bucket:
                return
            try:
                session = factory()
            except Exception as exc:  # noqa: BLE001 — 建连失败不该让整批抛错
                if on_error == "raise":
                    raise
                for chunk, names in bucket:
                    for name in names:
                        outcome.errors[name] = exc
                return
            try:
                for chunk, names in bucket:
                    one(chunk, names, session)
            finally:
                try:
                    closer(session)
                except Exception:  # noqa: BLE001 — 关闭失败不影响结果
                    pass

        with ThreadPoolExecutor(max_workers=effective) as pool:
            futures = [pool.submit(worker, bucket) for bucket in buckets]
            for future in futures:
                future.result()
        return outcome

    def get_klines_batch(
        self,
        codes: list[str],
        *,
        period: str = "day",
        start: int = 0,
        count: int = 420,
        workers: int = 1,
        on_error: str = "collect",
        kind: str = "auto",
    ) -> BatchOutcome:
        """批量 K 线（``0x052D``）。K 线只能单代码，靠 ``workers`` 并发。"""
        factory, closer = self._batch_harness(workers)
        return batch_module.run_parallel(
            self._dedupe(codes),
            lambda code, session=None: self._klines_with(
                session if session is not None else self._session,
                code, period, start, count, kind,
            ),
            workers=workers,
            key=lambda c: self._normalize_key(c),
            on_error=on_error,
            session_factory=factory,
            close_factory=closer,
        )

    def get_ticks_today_batch(
        self,
        codes: list[str],
        *,
        start: int = 0,
        count: int = 1800,
        workers: int = 1,
        on_error: str = "collect",
    ) -> BatchOutcome:
        """批量当日逐笔（``0x0FC5``）。"""
        factory, closer = self._batch_harness(workers)
        return batch_module.run_parallel(
            self._dedupe(codes),
            lambda code, session=None: self._ticks_today_with(
                session if session is not None else self._session, code, start, count
            ),
            workers=workers,
            key=lambda c: self._normalize_key(c),
            on_error=on_error,
            session_factory=factory,
            close_factory=closer,
        )

    def get_ticks_history_batch(
        self,
        codes: list[str],
        trading_date: Any,
        *,
        start: int = 0,
        count: int = 1800,
        workers: int = 1,
        on_error: str = "collect",
    ) -> BatchOutcome:
        """批量历史逐笔（``0x0FC6``）。``trading_date``: date 或 yyyymmdd int。"""
        raw = _date_to_raw(trading_date)
        factory, closer = self._batch_harness(workers)
        return batch_module.run_parallel(
            self._dedupe(codes),
            lambda code, session=None: self._ticks_history_with(
                session if session is not None else self._session, code, raw, start, count
            ),
            workers=workers,
            key=lambda c: self._normalize_key(c),
            on_error=on_error,
            session_factory=factory,
            close_factory=closer,
        )

    def get_minutes_today_batch(
        self,
        codes: list[str],
        *,
        workers: int = 1,
        on_error: str = "collect",
    ) -> BatchOutcome:
        """批量当日分时（``0x0537``）。"""
        factory, closer = self._batch_harness(workers)
        return batch_module.run_parallel(
            self._dedupe(codes),
            lambda code, session=None: self._minutes_today_with(
                session if session is not None else self._session, code
            ),
            workers=workers,
            key=lambda c: self._normalize_key(c),
            on_error=on_error,
            session_factory=factory,
            close_factory=closer,
        )

    def get_finance_batch(
        self,
        codes: list[str],
        *,
        batch_size: int = DEFAULT_CODE_BATCH,
        workers: int = 1,
        on_error: str = "collect",
        split_on_error: bool = True,
    ) -> BatchOutcome:
        """批量财务（``0x0010``）。响应自带代码，按记录自身代码归位。"""
        factory, closer = self._batch_harness(workers)

        def work(chunk: list[str], session: Any = None) -> list:
            records = self._finance_with(
                session if session is not None else self._session, chunk
            )
            # 按记录自身代码排序，使其与请求顺序对齐
            index = {f"{r.code}": r for r in records}
            ordered = []
            for code in chunk:
                _, number = self._market_of(code)
                rec = index.get(number)
                if rec is None:
                    raise TransportError(f"finance record missing for {code}")
                ordered.append(rec)
            return ordered

        return batch_module.run_batches(
            self._dedupe(codes),
            work,
            batch_size=batch_size,
            workers=workers,
            key=lambda c: self._normalize_key(c),
            on_error=on_error,
            split_on_error=split_on_error,
            session_factory=factory,
            close_factory=closer,
        )

    def get_capital_changes_batch(
        self,
        codes: list[str],
        *,
        batch_size: int = DEFAULT_CODE_BATCH,
        workers: int = 1,
        on_error: str = "collect",
        split_on_error: bool = True,
    ) -> BatchOutcome:
        """批量股本变迁（``0x000F``）。响应自带代码，按记录自身代码归位。"""
        factory, closer = self._batch_harness(workers)

        def work(chunk: list[str], session: Any = None) -> list:
            blocks = self._capital_changes_with(
                session if session is not None else self._session, chunk
            )
            index = {b.code: b for b in blocks}
            ordered = []
            for code in chunk:
                _, number = self._market_of(code)
                block = index.get(number)
                if block is None:
                    raise TransportError(f"capital-change block missing for {code}")
                ordered.append(block)
            return ordered

        return batch_module.run_batches(
            self._dedupe(codes),
            work,
            batch_size=batch_size,
            workers=workers,
            key=lambda c: self._normalize_key(c),
            on_error=on_error,
            split_on_error=split_on_error,
            session_factory=factory,
            close_factory=closer,
        )

    def get_adjustment_factors_batch(
        self,
        codes: list[str],
        *,
        batch_size: int = 75,
        anchor_date: Any = None,
        start_date: Any = None,
        workers: int = 1,
        on_error: str = "collect",
        split_on_error: bool = True,
    ) -> BatchOutcome:
        """批量本地复权系数（``0x000F``）。

        ``batch_size`` 默认 75（与上游一致），可按连接池 Slot 数调大。
        单只证券的权息事件异常会让该只进 ``errors``，不影响其余。
        """
        factory, closer = self._batch_harness(workers)

        def work(chunk: list[str], session: Any = None) -> list:
            blocks = self._capital_changes_with(
                session if session is not None else self._session, chunk
            )
            index = {b.code: b for b in blocks}
            out = []
            for code in chunk:
                _, number = self._market_of(code)
                block = index.get(number)
                if block is None:
                    raise TransportError(f"capital-change block missing for {code}")
                out.append(
                    equity.build_adjustment_factors(
                        block, anchor_date=anchor_date, start_date=start_date
                    )
                )
            return out

        return batch_module.run_batches(
            self._dedupe(codes),
            work,
            batch_size=batch_size,
            workers=workers,
            key=lambda c: self._normalize_key(c),
            on_error=on_error,
            split_on_error=split_on_error,
            session_factory=factory,
            close_factory=closer,
        )

    @staticmethod
    def _normalize_key(code: str) -> str:
        if len(code) == 8 and code[:2] in quotes.MARKET_ID:
            return code
        if code.startswith(("6", "9", "5")):
            return f"sh{code}"
        if code.startswith(("4", "8")):
            return f"bj{code}"
        return f"sz{code}"

    @classmethod
    def _dedupe(cls, codes: list[str]) -> list[str]:
        """按规范化后的代码去重（保持首次出现顺序）。

        批量结果以代码为键，重复代码既浪费请求又会互相覆盖，所以在入口去掉。
        返回规范化后的代码，使键与实际请求一致。
        """
        seen: set[str] = set()
        out: list[str] = []
        for code in codes:
            normalized = cls._normalize_key(code)
            if normalized not in seen:
                seen.add(normalized)
                out.append(normalized)
        return out


def _today_yyyymmdd() -> int:
    d = date.today()
    return d.year * 10000 + d.month * 100 + d.day


def _date_to_raw(value: Any) -> int:
    """把 ``date`` / ``datetime`` / ``"YYYY-MM-DD"`` / ``"YYYYMMDD"`` /
    ``yyyymmdd int`` / ``(年,月,日[,…])`` 统一成 ``yyyymmdd`` 整数。

    复用 ``workday.parse_date`` 以保证全库日期解析一致——曾经只认 ``date``
    与 ``int``，传字符串会报 ``invalid literal for int()``；整数也曾经原样
    透传，导致 ``12345`` 这种非法值被静默当作日期发出。
    """
    from .workday import yyyymmdd

    return yyyymmdd(value)


def _raw_to_date(raw: int) -> date:
    year, rem = divmod(raw, 10000)
    month, day = divmod(rem, 100)
    return date(year, month, day)


def _category_id(name: str | int) -> int:
    if isinstance(name, int):
        return name
    return category_module.CATEGORY_NAMES.get(name, 6)


def _sort_id(name: str | int | None) -> int:
    if name is None:
        return 0
    if isinstance(name, int):
        return name
    return category_module.SORT_TYPES.get(name, 0)

from .tier4 import MoneyFlowRecord, QuoteRefreshRecord
from .resources import FileContentChunk
from .minutes import MinuteSeries
from .limits import SpecialLimitPage
from .extras import DelistedBar, SparklineSeries
from .equity import AdjustmentFactorResponse
from .corporate import CapitalChangeBlock, FinanceRecord
from .company import BlockMeta, CompanyInfoCategory
from .category import CategoryQuotePage