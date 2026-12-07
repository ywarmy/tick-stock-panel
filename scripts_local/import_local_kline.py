#!/usr/bin/env python
"""把本机 通达信/自建 前复权日K CSV 导入 TSP (tick-stock-panel) 本地 parquet 存储。

数据来源: /hostkline/adj_*.csv  (无表头: symbol,date,open,close,high,low,volume,amount)
目标:     $DATA_DIR/kline_daily/date=YYYY-MM-DD/part.parquet  + 重算 kline_daily_enriched

用法 (容器内):  /app/.venv/bin/python /scripts_local/import_local_kline.py [--full|--incremental]
  --full         备份并清空现有 kline_daily / kline_daily_enriched 后全量导入 (默认)
  --incremental  只导入本地 CSV 中晚于 enriched 最新日期的行
"""
from __future__ import annotations

import argparse
import shutil
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

SRC = Path("/hostkline")
# 增量模式固定回看天数: 覆盖「盘中快照已写分区」造成的 cutoff 陷阱, 让收盘后的权威行能重导。
# 3 天足够覆盖周末/节假日后的一次补导(幂等 merge-upsert, 重复跑不产生重复行)。
REPLAY_DAYS = 3
# 文件名 -> 交易所后缀
FILES = {
    "adj_sh_main.csv": ".SH",
    "adj_star.csv": ".SH",
    "adj_sz_main.csv": ".SZ",
    "adj_sme.csv": ".SZ",
    "adj_chnext.csv": ".SZ",
}
COLS = ["symbol", "date", "open", "close", "high", "low", "volume", "amount"]


def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def read_local() -> pl.DataFrame:
    schema = {"symbol": pl.Utf8, "date": pl.Utf8, "open": pl.Float64, "close": pl.Float64,
              "high": pl.Float64, "low": pl.Float64, "volume": pl.Float64, "amount": pl.Float64}
    frames = []
    for name, suffix in FILES.items():
        path = SRC / name
        if not path.exists():
            log(f"skip missing {path}")
            continue
        t0 = time.time()
        df = pl.read_csv(path, has_header=False, new_columns=COLS, schema=schema)
        df = df.with_columns(
            (pl.col("symbol").str.strip_chars() + pl.lit(suffix)).alias("symbol"),
            pl.col("date").str.slice(0, 10).str.to_date("%Y-%m-%d").alias("date"),
        ).select(["symbol"] + COLS[1:])
        df = df.filter(pl.col("date").is_not_null() & pl.col("close").is_not_null())
        frames.append(df)
        log(f"{name}: {df.height} rows {df['date'].min()}~{df['date'].max()} ({time.time()-t0:.1f}s)")
    out = pl.concat(frames, how="diagonal_relaxed")
    out = out.unique(subset=["symbol", "date"], keep="last").sort(["date", "symbol"])
    log(f"total {out.height} rows, {out['symbol'].n_unique()} symbols, {out['date'].n_unique()} trading days")
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--incremental", action="store_true")
    args = ap.parse_args()

    from app.config import settings
    from app.indicators.pipeline import run_pipeline
    from app.parquet import parquet_glob
    from app.tickflow.repository import DataStore, KlineRepository

    store = DataStore()
    repo = KlineRepository(store)
    data_dir: Path = store.data_dir
    daily_dir = data_dir / "kline_daily"
    enriched_dir = data_dir / "kline_daily_enriched"

    log(f"DATA_DIR={data_dir}")
    df = read_local()

    if args.incremental:
        latest = max((p.name[5:] for p in enriched_dir.glob("date=*")), default=None) if enriched_dir.exists() else None
        if latest:
            # 2026-12-02: 固定回看 REPLAY_DAYS 天, 不再「严格晚于 enriched 最新日期」。
            # 盘中实时快照会先把当天分区写进 kline_daily / kline_daily_enriched, 于是
            # cutoff == 当天 → 收盘后 CSV 的权威行永远进不来, 分区长期停留在「盘中快照未定版」。
            cutoff = date.fromisoformat(latest) - timedelta(days=REPLAY_DAYS)
            df = df.filter(pl.col("date") >= cutoff)
            log(f"incremental: rows >= {cutoff} (replay {REPLAY_DAYS}d from {latest}) -> {df.height}")
    else:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        bak = data_dir / f"_bak_tickflow_{stamp}"
        bak.mkdir(parents=True, exist_ok=True)
        for d in (daily_dir, enriched_dir):
            if d.exists():
                log(f"backup {d.name} -> {bak.name}")
                shutil.move(str(d), str(bak / d.name))
        log(f"cleared kline_daily / kline_daily_enriched (backup: {bak})")

    if df.is_empty():
        log("nothing to import")
    else:
        t0 = time.time()
        repo.append_daily(df)
        log(f"daily written ({time.time()-t0:.1f}s)")
        repo.refresh_view("kline_daily", parquet_glob(data_dir / "kline_daily"))

    t0 = time.time()
    if args.incremental:
        # 重导窗口内的 enriched 分区可能是盘中快照派生物(或被同日快照覆盖) → 先移到备份,
        # 否则 new_dates_only=True 见「日期已存在」直接跳过, 权威行永远不进 enriched。
        if not df.is_empty():
            stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            bak = data_dir / f"_bak_enriched_replay_{stamp}"
            moved = 0
            for ds in sorted({d.isoformat() for d in df["date"].unique().to_list()}):
                part = enriched_dir / f"date={ds}"
                if part.exists():
                    bak.mkdir(parents=True, exist_ok=True)
                    shutil.move(str(part), str(bak / part.name))
                    moved += 1
            log(f"enriched replay: moved {moved} partition(s) -> {bak.name if moved else 'nothing'}")
            # 只保留最近 2 份重导备份，避免每天累积
            stale = sorted(data_dir.glob("_bak_enriched_replay_*"))[:-2]
            for old in stale:
                shutil.rmtree(old, ignore_errors=True)
        days = run_pipeline(data_dir=data_dir, new_dates_only=True)
    else:
        days = run_pipeline(data_dir=data_dir)
    log(f"enriched rebuilt: {days} rows written ({time.time()-t0:.1f}s)")

    repo.refresh_view("kline_daily_enriched", parquet_glob(data_dir / "kline_daily_enriched"))
    try:
        repo.rebuild_views()
    except Exception as e:  # noqa: BLE001
        log(f"rebuild_views soft-fail: {e}")
    log("done. restart container to drop stale in-memory caches: docker compose restart")


if __name__ == "__main__":
    main()
