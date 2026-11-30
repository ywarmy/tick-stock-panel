"""mytdx: 通达信 7709 行情协议客户端 + 7615/TQLEX F10 HTTP 网关。

顶层导出常用入口，无需知道内部模块路径::

    from mytdx import QuoteClient, F10Client, WorkdayService

    with QuoteClient() as c:
        snap = c.get_snapshot(["sz000001", "sh600519"])

Rust 连接池在独立 wheel 里（``mytdx_native``），按需导入::

    from mytdx_native import NativePool

本模块刻意**不**在导入期拉入 ``mytdx_native``——协议解析层是纯标准库，
源码方式使用时不需要已编译的扩展。
"""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError
from typing import Any
from importlib.metadata import version as _pkg_version

from .classify import (
    CATEGORY_A_SHARE,
    CATEGORY_B_SHARE,
    CATEGORY_BOND,
    CATEGORY_ETF,
    CATEGORY_INDEX,
    CATEGORY_PRIVATE_CONVERTIBLE_BOND,
    CATEGORY_UNKNOWN,
    classify_board,
    classify_security,
    describe_security,
)
from .pull import PullPoller, PullResult, default_active_session, split_batches
from .equity import (
    AdjustmentFactor,
    AdjustmentFactorResponse,
    MODE_NAMES,
    build_adjustment_factors,
)
from .exceptions import (
    ConnectTimeoutError,
    ConnectionClosedError,
    F10Error,
    FrameError,
    MissingCodesError,
    MytdxError,
    PoolBusyError,
    ProtocolError,
    ResourceFormatError,
    ResponseTimeoutError,
    TdxStatsDateError,
    TransportCloseTimeoutError,
    TransportError,
    UnsupportedCommandError,
)
from .f10 import F10Client, F10Response, F10Table
from .financial import (
    FINANCIAL_FIELDS,
    FinancialFileInfo,
    FinancialRecord,
    download_records,
    list_archive_files,
    open_calc_client,
)
from .helpers import (
    DailyPriceLimit,
    DailyPriceLimitTable,
    DailyShareCapital,
    DailyShareCapitalTable,
    HelperApi,
    StockProfile,
    StockProfileTable,
    StockTopic,
    StockTopics,
)
from .frame import Response
from .paging import (
    DEFAULT_CODE_PAGE_SIZE,
    DEFAULT_KLINE_PAGE_SIZE,
    DEFAULT_TRADE_PAGE_SIZE,
    MAX_CODE_PAGE_SIZE,
    MAX_KLINE_PAGE_SIZE,
    MAX_TRADE_PAGE_SIZE,
    all_security_codes,
    all_stocks,
    all_ticks,
    all_a_shares,
    all_etfs,
    all_indices,
    filter_security_codes,
    iter_klines,
    iter_security_codes,
    iter_tick_pages,
    security_code_strings,
)
from .limits import (
    MAX_SCAN_SPECIAL_ROWS,
    scan_special,
)
from .transport import FixtureCase, FixtureTransport, InMemoryTransport
from .hosts import HostProbeResult, load_ranking, rank_hosts_from_cache, refresh_server_ranking, probe_hosts
from .workday import WorkdayService

__all__ = [
    # 客户端
    "QuoteClient",
    "TdxSession",
    "F10Client",
    "F10Response",
    "F10Table",
    # 专业财报（tdxfin/gpcw）
    "FinancialRecord",
    "FinancialFileInfo",
    "FINANCIAL_FIELDS",
    "open_calc_client",
    "list_archive_files",
    "download_records",
    "WorkdayService",
    # 组合层 helpers
    "HelperApi",
    "DailyPriceLimit",
    "DailyPriceLimitTable",
    "DailyShareCapital",
    "DailyShareCapitalTable",
    "StockProfile",
    "StockProfileTable",
    "StockTopic",
    "StockTopics",
    # 复权系数
    "AdjustmentFactor",
    "AdjustmentFactorResponse",
    "MODE_NAMES",
    "build_adjustment_factors",
    # 证券分类
    "classify_security",
    "classify_board",
    "describe_security",
    "CATEGORY_A_SHARE",
    "CATEGORY_B_SHARE",
    "CATEGORY_ETF",
    "CATEGORY_INDEX",
    "CATEGORY_BOND",
    "CATEGORY_PRIVATE_CONVERTIBLE_BOND",
    "CATEGORY_UNKNOWN",
    # 自动翻页
    "all_security_codes",
    "all_stocks",
    "all_ticks",
    "all_a_shares",
    "all_etfs",
    "all_indices",
    "filter_security_codes",
    "iter_klines",
    "iter_security_codes",
    "iter_tick_pages",
    "security_code_strings",
    "scan_special",
    "MAX_SCAN_SPECIAL_ROWS",
    "DEFAULT_CODE_PAGE_SIZE",
    "MAX_CODE_PAGE_SIZE",
    "DEFAULT_KLINE_PAGE_SIZE",
    "MAX_KLINE_PAGE_SIZE",
    "DEFAULT_TRADE_PAGE_SIZE",
    "MAX_TRADE_PAGE_SIZE",
    # 离线测试
    "InMemoryTransport",
    "FixtureTransport",
    "FixtureCase",
    # 数据模型
    "Response",
    # 0x0547 增量刷新轮询器
    "PullPoller",
    "PullResult",
    "default_active_session",
    "split_batches",
    # 异常
    "MytdxError",
    "ProtocolError",
    "FrameError",
    "MissingCodesError",
    "TransportError",
    "ConnectionClosedError",
    "ConnectTimeoutError",
    "ResponseTimeoutError",
    "PoolBusyError",
    "TransportCloseTimeoutError",
    "ResourceFormatError",
    "TdxStatsDateError",
    "UnsupportedCommandError",
    "F10Error",
    # 主站排名
    "HostProbeResult",
    "load_ranking",
    "rank_hosts_from_cache",
    "refresh_server_ranking",
    "probe_hosts",
    # 元信息
    "__version__",
]

try:
    __version__ = _pkg_version("mytdx")
except PackageNotFoundError:  # 源码方式使用（未 pip install）
    __version__ = "0+unknown"


def __getattr__(name: str) -> Any:
    """延迟导入重量级符号，避免 ``import mytdx`` 就拉起全部子模块。

    这样 ``from mytdx import QuoteClient`` 与 ``from mytdx import *`` 都能工作，
    同时把 ``client``/``session`` 的导入推迟到真正用到时，循环导入风险为零。
    """
    if name in ("QuoteClient", "TdxSession"):
        from . import client as _client
        from . import session as _session

        return {"QuoteClient": _client.QuoteClient, "TdxSession": _session.TdxSession}[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
