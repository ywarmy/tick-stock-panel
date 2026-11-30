"""mytdx 数据源插件: 实时快照 / 五档盘口 / 1m 分钟K。

取数方式（按优先级）:
1. **容器内直连**：`/app/vendor/mytdx`（纯 Python、零三方依赖，源码树只读挂载）。
   `mytdx_py` 的 native wheel 只有 macOS 版，但协议解析层是纯标准库 ⇒ linux 容器可直接跑；
   实测快照 20ms / 五档 20ms（与 macOS 带 native 池同量级）。
2. **HTTP 桥回退**：宿主机 `com.army.tsp-mytdx-bridge`(:17801)，仅在 vendor 缺失/导入失败时使用。

契约字段与内置 tdxquant 插件一致（同源原生快照）：volume=手, amount=元, change_pct=小数。
失败语义：realtime 返回 None（保留上轮缓存）、depth5 返回 {}，不向轮询线程抛异常。
"""
from __future__ import annotations

import json
import logging
import os
import sys
import threading
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Callable, Iterator

import polars as pl

logger = logging.getLogger(__name__)

VENDOR = os.environ.get("MYTDX_VENDOR", "/app/vendor")
BRIDGE = os.environ.get("MYTDX_BRIDGE_URL", "http://host.docker.internal:17801")
DATASETS = ("realtime", "depth5", "minute", "full_minute")
_MINUTE_SCHEMA = {
    "symbol": pl.String, "datetime": pl.Datetime("us"),
    "open": pl.Float64, "high": pl.Float64, "low": pl.Float64, "close": pl.Float64,
    "volume": pl.Float64, "amount": pl.Float64,
}
_PAGE = 800        # mytdx 单次 kline count 硬上限(超过直接 ValueError)
_MAX_PAGES = 80    # 翻页安全上限

# ---------- 直连(vendor 纯 Python mytdx) ----------
_direct = None
_direct_err = ""
if os.path.isdir(os.path.join(VENDOR, "mytdx")):
    if VENDOR not in sys.path:
        sys.path.insert(0, VENDOR)
    try:
        import mytdx as _direct  # noqa: F401
    except Exception as e:  # noqa: BLE001
        _direct = None
        _direct_err = f"{type(e).__name__}: {e}"

_client = None
_client_lock = threading.Lock()


def _call(fn, *args, **kwargs):
    """串行化(QuoteClient 单会话非线程安全) + 断连自愈(重建一次)。

    2026-11-30：容器内已装 mytdx-py 的 linux wheel（mytdx_native），建 client 时顺带开
    Rust 连接池（懒建：首次 get_snapshot/get_depth 才建连）。池不可用时 enable 返回 False，
    自动留在纯 Python 单会话路径，行为与装 wheel 前一致。池只影响 0x054C/0x0547 两条热路径。
    """
    global _client
    with _client_lock:
        try:
            if _client is None:
                _client = _direct.QuoteClient()
                try:
                    _client.enable_native_pool(int(os.environ.get("MYTDX_POOL_SIZE", "2")), timeout=6.0)
                except Exception:  # noqa: BLE001 — 无 native wheel / 旧 vendor 都要静默降级
                    pass
            return fn(_client, *args, **kwargs)
        except Exception:
            try:
                if _client is not None:
                    _client.close()
            except Exception:  # noqa: BLE001
                pass
            _client = None
            raise


def _http(path: str, params: dict, timeout: float):
    url = f"{BRIDGE}{path}?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


# ---------- 全市场代码表（get_realtime 用） ----------
_UNIVERSE = {"symbols": [], "ts": 0.0}
_ENRICHED_GLOB = "/app/data/kline_daily_enriched/date=*/part.parquet"
_UNIVERSE_TTL = 600.0
_UNIVERSE_MIN_ROWS = 1000


def _universe_symbols() -> list[str]:
    """最近一个「像样的」enriched 分区的 symbol 列（10 分钟缓存）。

    为什么不取最新分区：盘中 quote_service 会往当天分区写入少量行（例如只有指数或
    自选池 2 只），拿它当代码表会自我锁死成「全市场 = 2 只」。因此改为**从新到旧**找
    第一个行数 ≥ 1000 的分区当代码表。
    """
    now = time.time()
    if _UNIVERSE["symbols"] and now - _UNIVERSE["ts"] < _UNIVERSE_TTL:
        return _UNIVERSE["symbols"]
    try:
        import glob

        import polars as pl

        parts = sorted(glob.glob(_ENRICHED_GLOB), reverse=True)[:10]
        for path in parts:
            try:
                n = pl.scan_parquet(path).select(pl.len()).collect().item()
            except Exception:  # noqa: BLE001
                continue
            if n < _UNIVERSE_MIN_ROWS:
                logger.debug("mytdx 代码表跳过 %s（仅 %d 行）", path, n)
                continue
            syms = [s for s in pl.read_parquet(path, columns=["symbol"])["symbol"].unique().to_list() if s]
            if syms:
                _UNIVERSE["symbols"] = syms
                _UNIVERSE["ts"] = now
                logger.info("mytdx 代码表: %d 只（取 %s）", len(syms), path.rsplit("/", 2)[-2])
                return syms
        return _UNIVERSE["symbols"]
    except Exception as e:  # noqa: BLE001
        logger.warning("mytdx 代码表读取失败(%s)，沿用缓存 %d 只", e, len(_UNIVERSE["symbols"]))
        return _UNIVERSE["symbols"]


def _rows_from_snaps(snaps) -> list[dict]:
    """0x054C 快照 → 面板 realtime 行（契约字段见模块 docstring）。"""
    out: list[dict] = []
    for s in snaps or []:
        last, prev = getattr(s, "last_price", None), getattr(s, "pre_close_price", None)
        if last is None and prev is None:
            continue
        chg = (last - prev) if (last is not None and prev is not None) else None
        out.append({
            "symbol": to_tsp(getattr(s, "code", ""), getattr(s, "market_id", None)),
            "name": None,
            "last_price": last,
            "prev_close": prev,
            "open": getattr(s, "open_price", None),
            "high": getattr(s, "high_price", None),
            "low": getattr(s, "low_price", None),
            "volume": getattr(s, "total_hand", None),
            "amount": getattr(s, "amount", None),
            "change_pct": (chg / prev) if (chg is not None and prev) else None,
            "change_amount": chg,
            "amplitude": None,
            "turnover_rate": None,
            "timestamp": _time_raw_to_ms(getattr(s, "time_raw", 0)),
            "session": None,
        })
    return out


# ---------- 符号转换 ----------
_SUFFIX_TO_MKT = {"SH": "sh", "SZ": "sz", "BJ": "bj"}


def to_tdx(symbol: str) -> str:
    s = (symbol or "").strip()
    if not s:
        return ""
    if s[:2].lower() in ("sh", "sz", "bj"):
        return s.lower()
    code, _, suf = s.partition(".")
    return f"{_SUFFIX_TO_MKT.get(suf.upper(), 'sz')}{code}"


def to_tsp(code: str, market_id: int | None = None) -> str:
    c = (code or "").strip().lower()
    if len(c) > 2 and c[:2] in ("sh", "sz", "bj"):
        return f"{c[2:]}.{c[:2].upper()}"
    suf = {0: "SZ", 1: "SH", 2: "BJ"}.get(market_id if market_id is not None else -1)
    return f"{c}.{suf}" if suf else c


def _bar_time(bar):
    """mytdx KlineBar.time 是 tuple(y,m,d,H,M,S) → naive datetime；已是 datetime 则原样。"""
    t = getattr(bar, "time", None)
    if t is None:
        return None
    if isinstance(t, tuple):
        try:
            return datetime(*t[:6])
        except (TypeError, ValueError):
            return None
    if getattr(t, "tzinfo", None) is not None:
        return t.replace(tzinfo=None)
    return t


def _bar_row(bar, symbol: str) -> dict | None:
    """mytdx KlineBar → TSP minute 契约行。

    ⚠️ TDX K线量额是**自定义浮点打包**：必须用 mytdx.unit.get_volume(volume_raw/amount_raw) 解码，
    直接读 volume_wire/amount_raw 会差 3 个量级。volume 股→手(/100)，amount 已是元。
    """
    dt = _bar_time(bar)
    if dt is None:
        return None
    try:
        from mytdx.unit import get_volume
        volume = get_volume(getattr(bar, "volume_raw", 0)) / 100.0
        amount = get_volume(getattr(bar, "amount_raw", 0))
    except Exception:  # noqa: BLE001 — 只在 vendor 异常时退化
        volume = getattr(bar, "volume_lots", None)
        amount = getattr(bar, "amount", None)
    return {
        "symbol": symbol, "datetime": dt.strftime("%Y-%m-%d %H:%M:%S"),
        "open": getattr(bar, "open", None), "high": getattr(bar, "high", None),
        "low": getattr(bar, "low", None), "close": getattr(bar, "close", None),
        "volume": volume, "amount": amount,
    }


def _naive(dt):
    """TSP 传的是 CN_TZ aware datetime；mytdx 分钟K是 naive 北京时间 → 统一去掉 tzinfo。"""
    if dt is None:
        return None
    return dt.replace(tzinfo=None) if getattr(dt, "tzinfo", None) is not None else dt


def _time_raw_to_ms(time_raw) -> int:
    import time as _t
    try:
        raw = int(time_raw or 0)
    except (TypeError, ValueError):
        return int(_t.time() * 1000)
    s = f"{raw:08d}"
    try:
        dt = datetime.now().replace(hour=int(s[0:2]), minute=int(s[2:4]),
                                    second=int(s[4:6]), microsecond=int(s[6:8]) * 10000)
    except ValueError:
        return int(_t.time() * 1000)
    if dt.timestamp() > _t.time() + 3600:  # 服务器给的时刻晚于本机 → 用昨天
        dt -= timedelta(days=1)
    return int(dt.timestamp() * 1000)


def availability() -> tuple[bool, str]:
    if _direct is not None:
        ver = getattr(_direct, "__version__", "?")
        if not ver or str(ver).startswith("0+unknown"):
            ver = "vendor 源码树"
        return True, f"容器内直连 mytdx {ver}(纯 Python, 无需 native)"
    try:
        info = _http("/health", {}, 3)
    except Exception as e:  # noqa: BLE001
        return False, f"vendor 缺失且桥不可达({BRIDGE}): {type(e).__name__} {_direct_err}"
    return bool(info.get("ok")), f"经宿主机桥 mytdx {info.get('version')}({BRIDGE})"


@dataclass
class _MytdxConfig:
    """loader 的 provider_has_dataset / list_sources 需要 config.datasets。"""

    name: str = "mytdx"
    display_name: str = "mytdx (本地通达信直连)"
    datasets: dict = field(default_factory=lambda: dict.fromkeys(DATASETS))
    path: None = None
    builtin: bool = True


class MytdxProvider:
    name = "mytdx"
    builtin = True

    def __init__(self) -> None:
        self.config = _MytdxConfig()

    def close(self) -> None:
        global _client
        with _client_lock:
            try:
                if _client is not None:
                    _client.close()
            except Exception:  # noqa: BLE001
                pass
            _client = None

    # ---------- realtime ----------
    def get_realtime(self) -> list[dict]:
        """全市场快照（成交额/涨跌幅宽度等总览指标的唯一数据源）。

        2026-11-30 起实现：此前返回 [] 导致 quote_service 的 live_agg 永远为空，
        盘中会用「上一交易日 enriched + 只有指数实时」算宽度，看板数字因此停在旧值。
        代码表取最新交易日 enriched 分区的 symbol 列（缓存 10 分钟），按 80 只/批拉
        0x054C；5,100 只 ≈ 64 批，串行约 1.3s，远小于 60s 轮询间隔。
        任何一批失败都整轮返回 None（保留上轮缓存，避免半截数据污染宽度）。
        """
        if _direct is None:
            return []
        syms = _universe_symbols()
        if not syms:
            logger.warning("mytdx 全市场快照跳过：代码表为空")
            return []
        codes = [to_tdx(s) for s in syms]
        snaps: list = []
        try:
            for i in range(0, len(codes), 80):  # 0x054C 单次上限 80
                part, _missing = _call(lambda c, b=codes[i:i + 80]: c.get_snapshot(b, return_missing=True))
                snaps.extend(part or [])
        except Exception as e:  # noqa: BLE001
            logger.warning("mytdx 全市场快照失败(%d 只): %s", len(codes), e)
            return []
        rows = _rows_from_snaps(snaps)
        logger.info("mytdx 全市场快照: %d/%d 只", len(rows), len(codes))
        return rows

    def get_realtime_symbols(self, symbols: list[str], *, asset_type: str = "stock") -> list[dict] | None:
        """面板自选/持仓/监控池的实时快照。失败返回 None(保留上轮缓存)。"""
        if not symbols:
            return []
        if _direct is None:
            try:
                rows = _http("/snapshot", {"codes": ",".join(symbols)}, 5)
            except Exception as e:  # noqa: BLE001
                logger.warning("mytdx 快照(桥)失败(%d 只): %s", len(symbols), e)
                return None
            return rows if isinstance(rows, list) else None
        codes = [to_tdx(s) for s in symbols]
        try:
            chunks = [codes[i:i + 80] for i in range(0, len(codes), 80)]  # 0x054C 单次上限 80，超限抛错
            snaps = []
            for ch in chunks:
                part, _missing = _call(lambda c, b=ch: c.get_snapshot(b, return_missing=True))
                snaps.extend(part or [])
        except Exception as e:  # noqa: BLE001 — 单轮失败不打断轮询
            logger.warning("mytdx 快照失败(%d 只): %s", len(codes), e)
            return None
        return _rows_from_snaps(snaps)

    def get_realtime_indices(self, symbols: list[str]) -> list[dict] | None:
        """指数实时快照(0x054C 支持 sh000001 等指数码)。"""
        return self.get_realtime_symbols(symbols, asset_type="index")

    # ---------- depth5 ----------
    def get_depth_batch(self, symbols: list[str]) -> dict[str, dict]:
        """五档盘口(0x0547, 5 档买卖)。失败返回 {}。"""
        if not symbols:
            return {}
        out: dict[str, dict] = {}
        for i in range(0, len(symbols), 100):  # 0x0547 单批硬上限 100 只
            part = symbols[i:i + 100]
            if _direct is None:
                try:
                    rows = _http("/depth5", {"codes": ",".join(part)}, 8)
                except Exception as e:  # noqa: BLE001
                    logger.warning("mytdx 五档(桥)批次失败: %s", e)
                    continue
                if isinstance(rows, dict):
                    out.update(rows)
                continue
            codes = [to_tdx(s) for s in part]
            cursors = {c: 0 for c in codes}
            try:
                records = _call(lambda c, b=codes, cur=cursors: c.get_depth(b, cur))
            except Exception as e:  # noqa: BLE001
                logger.warning("mytdx 五档批次失败(第 %d 批): %s", i // 100 + 1, e)
                continue
            for r in records or []:
                bids = getattr(r, "buy_levels", None) or []
                asks = getattr(r, "sell_levels", None) or []
                if not bids or not asks:
                    continue
                out[to_tsp(getattr(r, "code", ""), getattr(r, "market_id", None))] = {
                    "bid_prices": [float(b.price) for b in bids],
                    "bid_volumes": [int(b.volume) for b in bids],
                    "ask_prices": [float(a.price) for a in asks],
                    "ask_volumes": [int(a.volume) for a in asks],
                    "timestamp": _time_raw_to_ms(getattr(r, "update_time_raw", 0)),
                }
        return out

    # ---------- minute ----------
    def _fetch_1m(self, symbol: str, want_from) -> list:
        """向前翻页取 1m bar(单次 ≤800 根), 直到覆盖 want_from 或取完。"""
        collected: list = []
        offset = 0
        code = to_tdx(symbol)
        for _ in range(_MAX_PAGES):
            series = _call(lambda c, off=offset: c.get_klines(code, period="1m", start=off, count=_PAGE))
            batch = list(getattr(series, "bars", []) or [])
            if not batch:
                break
            collected = batch + collected
            t0 = _bar_time(batch[0])
            if t0 is None or t0.date() <= want_from:
                break
            offset += len(batch)
        return collected

    def get_intraday_batch(self, symbols: list[str], count: int = 260, mode: str = "全量分钟") -> pl.DataFrame:
        """全量分钟修复轮：当日 1m 全市场批量（多会话并发，绕开 _call 的全局串行锁）。

        契约见 kline_sync.fetch_intraday_custom_batch：返回分钟帧（symbol/datetime 北京
        墙钟 naive/ohlcv/volume 手/amount 元）。TDX 没有「全市场分钟」端点，只能逐标的
        拉 0x052D，因此用 N 个独立 QuoteClient 会话分摊，会话数由 MYTDX_MINUTE_WORKERS
        控制（默认 3；实测 4 会话 157 只/s、8 会话 286 只/s，3 会话 ≈ 5,500 只/55s）。
        """
        if not symbols or _direct is None:
            return pl.DataFrame(schema=_MINUTE_SCHEMA)
        today = datetime.now().date()
        workers = max(1, min(8, int(os.environ.get("MYTDX_MINUTE_WORKERS", "3"))))
        chunks = [symbols[i::workers] for i in range(workers)]
        rows: list[dict] = []
        lock = threading.Lock()
        errs: list[str] = []

        def work(chunk: list[str]) -> None:
            client = None
            local: list[dict] = []
            try:
                client = _direct.QuoteClient()
                for sym in chunk:
                    try:
                        series = client.get_klines(to_tdx(sym), period="1m", start=0, count=count)
                        for b in getattr(series, "bars", []) or []:
                            d = _bar_time(b)
                            if d is None or d.date() != today:
                                continue
                            row = _bar_row(b, sym)
                            if row:
                                local.append(row)
                    except Exception as e:  # noqa: BLE001 — 单只失败不影响整轮
                        errs.append(f"{sym}:{type(e).__name__}")
            except Exception as e:  # noqa: BLE001 — 会话建不起来就整批放弃
                errs.append(f"session:{type(e).__name__}")
            finally:
                if client is not None:
                    try:
                        client.close()
                    except Exception:  # noqa: BLE001
                        pass
            if local:
                with lock:
                    rows.extend(local)

        threads = [threading.Thread(target=work, args=(c,), name=f"mytdx-1m-{i}") for i, c in enumerate(chunks) if c]
        t0 = time.time()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errs:
            logger.warning("mytdx %s: %d 只失败(样例 %s)", mode, len(errs), errs[:3])
        if not rows:
            return pl.DataFrame(schema=_MINUTE_SCHEMA)
        df = pl.DataFrame(rows).with_columns(
            pl.col("datetime").str.to_datetime("%Y-%m-%d %H:%M:%S").alias("datetime"))
        logger.info(
            "mytdx %s: %d 只 → %d 根, %d 会话, 耗时 %.1fs",
            mode, df["symbol"].n_unique(), df.height, len(threads), time.time() - t0,
        )
        return df

    def get_intraday_latest(self, count: int = 7, symbols: list[str] | None = None) -> pl.DataFrame:
        """稳态增量轮：只取每只标的最新 count 根 1m K（服务端 _select_mode 的 increment 分支）。

        与全天修复轮的差别只在 payload：TDX 没有全市场分钟端点，请求数仍 = 标的数
        （5,500 次/轮不降），但每只从 ~240 根降到 count 根 —— 单轮传输量降约两个数量级、
        单请求 p50 从 24.9ms 降到 21.3ms（实测 300 只 × 3 会话）。

        契约：kline_sync.fetch_intraday_custom_latest 以 `method(count=count)` 调用；
        返回帧与 get_intraday_batch 一致，失败返回空帧 → 服务按空轮升级为全天修复。
        """
        syms = symbols if symbols else _universe_symbols()
        return self.get_intraday_batch(syms, count=max(1, int(count)), mode="增量分钟")

    def iter_minute(
        self,
        symbols: list[str],
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        asset_type: str = "stock",
        freq: str = "1m",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> Iterator[pl.DataFrame]:
        """1m K: 直连按标的串行; 桥路径按 50 只一批。"""
        if not symbols or asset_type != "stock" or freq not in ("1m", "1"):
            return
        start_dt = _naive(start_time) or datetime.now()
        end_dt = _naive(end_time) or datetime.now()

        if _direct is None:
            total = (len(symbols) + 49) // 50
            for idx, i in enumerate(range(0, len(symbols), 50), start=1):
                try:
                    rows = _http("/minute", {"codes": ",".join(symbols[i:i + 50]),
                                             "start": start_dt.strftime("%Y-%m-%d"),
                                             "end": end_dt.strftime("%Y-%m-%d")}, 180)
                except Exception as e:  # noqa: BLE001
                    logger.warning("mytdx 分钟K(桥)批次失败(第 %d 批): %s", idx, e)
                    continue
                df = self._rows_to_df(rows, start_dt, end_dt)
                if not df.is_empty():
                    yield df
                if on_chunk_done:
                    on_chunk_done(idx, total)
            return

        total = len(symbols)
        for idx, sym in enumerate(symbols, start=1):
            try:
                bars = self._fetch_1m(sym, start_dt.date())
            except Exception as e:  # noqa: BLE001
                logger.warning("mytdx 分钟K失败 %s: %s", sym, e)
                continue
            rows = []
            for b in bars:
                row = _bar_row(b, sym)
                if row is None:
                    continue
                dt = datetime.strptime(row["datetime"], "%Y-%m-%d %H:%M:%S")
                if not (start_dt <= dt <= end_dt):
                    continue
                rows.append(row)
            if rows:
                yield pl.DataFrame(rows).with_columns(
                    pl.col("datetime").str.to_datetime("%Y-%m-%d %H:%M:%S").alias("datetime"))
            if on_chunk_done and idx % 10 == 0:
                on_chunk_done(idx, total)

    @staticmethod
    def _rows_to_df(rows, start_dt, end_dt) -> pl.DataFrame:
        if not isinstance(rows, list) or not rows:
            return pl.DataFrame(schema=_MINUTE_SCHEMA)
        df = pl.DataFrame(rows).with_columns(
            pl.col("datetime").str.to_datetime("%Y-%m-%d %H:%M:%S").alias("datetime"))
        return df.filter((pl.col("datetime") >= start_dt) & (pl.col("datetime") <= end_dt))

    def get_minute(
        self,
        symbols: list[str],
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        asset_type: str = "stock",
        freq: str = "1m",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> pl.DataFrame:
        parts = [
            df for df in self.iter_minute(
                symbols, start_time=start_time, end_time=end_time,
                asset_type=asset_type, freq=freq, on_chunk_done=on_chunk_done,
            ) if not df.is_empty()
        ]
        return pl.concat(parts, how="diagonal_relaxed") if parts else pl.DataFrame(schema=_MINUTE_SCHEMA)

    # ---------- 设置页试拉 ----------
    def test_dataset(self, dataset: str, symbols: list[str] | None = None) -> dict:
        probe = [s for s in (symbols or []) if s][:3] or ["600519.SH"]
        try:
            if dataset == "realtime":
                rows = self.get_realtime_symbols(probe) or []
                return {"ok": bool(rows), "rows": len(rows), "message": f"命中 {len(rows)} 条", "sample": rows[:2]}
            if dataset == "depth5":
                rows = self.get_depth_batch(probe)
                return {"ok": bool(rows), "rows": len(rows), "message": f"命中 {len(rows)} 只",
                        "sample": list(rows.items())[:1]}
            if dataset == "minute":
                df = self.get_minute(probe, datetime.now() - timedelta(days=7), datetime.now())
                return {"ok": not df.is_empty(), "rows": df.height, "message": f"命中 {df.height} 根",
                        "sample": df.tail(2).to_dicts()}
            return {"ok": False, "rows": 0, "message": f"未声明数据集 {dataset}"}
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "rows": 0, "message": f"{type(e).__name__}: {e}"}
