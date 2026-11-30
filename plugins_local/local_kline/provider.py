"""本地 K 线数据源插件。

把宿主机通达信前复权日K CSV(`/hostkline/adj_*.csv`, 无表头
`symbol,date,open,close,high,low,volume,amount`) 适配成面板的 daily 数据契约:

    symbol(600519.SH) / date(Date) / open / high / low / close / volume(手) / amount(元)

只做「取数」这一件事 —— 存储、指标(enriched)、策略、回测全部复用面板既有链路。
零网络、零限流；不含指数/ETF/实时/分钟/财务。
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterator

import polars as pl

logger = logging.getLogger(__name__)

SRC_DIR = Path("/hostkline")
# 文件名 -> 交易所后缀 (与 ~/.hermes/data/kline 的归档约定一致)
FILES: dict[str, str] = {
    "adj_sh_main.csv": ".SH",   # 沪市主板
    "adj_star.csv": ".SH",      # 科创板
    "adj_sz_main.csv": ".SZ",   # 深市主板
    "adj_sme.csv": ".SZ",       # 中小板
    "adj_chnext.csv": ".SZ",    # 创业板
}
COLS = ["symbol", "date", "open", "close", "high", "low", "volume", "amount"]
SCHEMA = {
    "symbol": pl.Utf8, "date": pl.Utf8, "open": pl.Float64, "close": pl.Float64,
    "high": pl.Float64, "low": pl.Float64, "volume": pl.Float64, "amount": pl.Float64,
}
# 面板契约列顺序
OUT_COLS = ["symbol", "date", "open", "high", "low", "close", "volume", "amount"]


def availability() -> tuple[bool, str]:
    """设置页探活: 只要 /hostkline 里有至少一个 adj_*.csv 即可用。"""
    if not SRC_DIR.is_dir():
        return False, "缺少 /hostkline 挂载(需在 compose 里挂 ~/.hermes/data/kline:/hostkline:ro)"
    found = [name for name in FILES if (SRC_DIR / name).is_file()]
    if not found:
        return False, f"/hostkline 下未找到 adj_*.csv(期望: {', '.join(FILES)})"
    return True, f"本地 CSV 就绪: {', '.join(found)}"


def _read_file(path: Path, suffix: str, symbols: set[str] | None) -> pl.DataFrame:
    """读一个归档文件并按符号过滤(过滤在读入后立即做, 峰值内存只多一列)。"""
    df = pl.read_csv(path, has_header=False, new_columns=COLS, schema=SCHEMA)
    df = df.with_columns(
        (pl.col("symbol").str.strip_chars() + pl.lit(suffix)).alias("symbol"),
        pl.col("date").str.slice(0, 10).str.to_date("%Y-%m-%d").alias("date"),
    )
    if symbols is not None:
        df = df.filter(pl.col("symbol").is_in(list(symbols)))
    df = df.filter(pl.col("date").is_not_null() & pl.col("close").is_not_null())
    return df.select(OUT_COLS)


def _to_date(value: datetime | None):
    if value is None:
        return None
    return value.date() if hasattr(value, "date") else value


@dataclass
class _LocalConfig:
    """轻量 config shim: loader 的 provider_has_dataset / list_sources 需要它。"""

    name: str = "local_kline"
    display_name: str = "本地K线 (通达信CSV)"
    datasets: dict = field(default_factory=lambda: {"daily": None})
    path: None = None
    builtin: bool = True


class LocalKlineProvider:
    """daily 能力提供方。面板只在「缺数据需要补齐」时调用。"""

    name = "local_kline"
    builtin = True

    def __init__(self) -> None:
        # custom loader 的 provider_has_dataset / list_sources 都读 provider.config.datasets
        self.config = _LocalConfig()

    def close(self) -> None:  # 注册表重建时调用
        return None

    # ---- 内部 ----
    @staticmethod
    def _files_for(symbols: list[str] | None) -> dict[Path, str]:
        """按请求的符号后缀挑文件, 避免为一只票读全部归档。"""
        out: dict[Path, str] = {}
        wanted = None
        if symbols:
            wanted = {".SH" if s.upper().endswith(".SH") else ".SZ" for s in symbols}
        for name, suffix in FILES.items():
            path = SRC_DIR / name
            if not path.is_file():
                continue
            if wanted is not None and suffix not in wanted:
                continue
            out[path] = suffix
        return out

    def iter_daily(
        self,
        symbols: list[str],
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        asset_type: str = "stock",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> Iterator[pl.DataFrame]:
        """分批产出日K(按归档文件分批), 供历史同步逐批落盘。"""
        if asset_type != "stock" or not symbols:
            return
        symset = {s.strip().upper() for s in symbols if s}
        if not symset:
            return
        start_d, end_d = _to_date(start_time), _to_date(end_time)
        files = self._files_for(sorted(symset))
        total = len(files)
        for idx, (path, suffix) in enumerate(files.items(), start=1):
            try:
                df = _read_file(path, suffix, symset)
            except Exception as e:  # noqa: BLE001 — 单文件坏不影响其它归档
                logger.warning("local_kline 读取 %s 失败: %s", path.name, e)
                continue
            if start_d is not None:
                df = df.filter(pl.col("date") >= start_d)
            if end_d is not None:
                df = df.filter(pl.col("date") <= end_d)
            if not df.is_empty():
                yield df.sort(["symbol", "date"])
            if on_chunk_done:
                on_chunk_done(idx, total)

    def get_daily(
        self,
        symbols: list[str],
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        asset_type: str = "stock",
        on_chunk_done: Callable[[int, int], None] | None = None,
    ) -> pl.DataFrame:
        chunks = [
            df for df in self.iter_daily(
                symbols, start_time=start_time, end_time=end_time,
                asset_type=asset_type, on_chunk_done=on_chunk_done,
            )
            if not df.is_empty()
        ]
        if not chunks:
            return pl.DataFrame()
        return pl.concat(chunks, how="diagonal_relaxed").unique(
            subset=["symbol", "date"], keep="last",
        ).sort(["symbol", "date"])

    def test_dataset(self, dataset: str, symbols: list[str] | None = None) -> dict:
        """设置页「试拉」用: 返回命中行数与样例, 不写盘。"""
        if dataset != "daily":
            return {"ok": False, "message": f"本地K线不支持数据集 {dataset}", "rows": 0}
        probe = symbols or ["600519.SH"]
        df = self.get_daily(probe, start_time=None, end_time=None)
        return {
            "ok": not df.is_empty(),
            "message": f"命中 {df.height} 行" if not df.is_empty() else "未命中(检查 /hostkline 内容与代码后缀)",
            "rows": df.height,
            "sample": df.tail(2).to_dicts() if not df.is_empty() else [],
        }
