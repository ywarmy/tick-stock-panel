#!/usr/bin/env python3
"""收盘后补跑一轮「全量分钟」落盘，补齐 14:56–15:00 的尾巴。

背景：盘中分钟落盘按偏好间隔跑（当前 300s），最后一轮通常落在 14:55 左右，
而 15:00 起 `MinuteRefreshService._gate_reason()` 返回 outside_trading_hours 直接不跑，
于是每根标的都缺收盘前的最后 4–5 根 1m K。本脚本直接调用服务的单轮逻辑（绕过时段门控），
把当天分区按 unique(symbol, datetime) 幂等合并重写一遍。

用法（容器内，/scripts_local 是只读挂载）：
    docker exec -w /app TickFlow_Stock_Panel /app/.venv/bin/python /scripts_local/minute_backfill.py
    ... --date 2026-11-30   指定日期（默认今天）
    ... --dry               只打印当前分区状态，不取数不落盘

退出码：0 = 成功（含「今天没有数据」的正常情况）；1 = 失败。
stdout 只输出一行 ASCII 摘要（cron no_agent 可直接投递），明细写 stderr。
"""
from __future__ import annotations

import argparse
import sys
from datetime import date, datetime

sys.path.insert(0, "/app")

DATA_DIR = "/app/data"


def _partition_path(day: str) -> str:
    return f"{DATA_DIR}/kline_minute/date={day}/part.parquet"


def _partition_stats(day: str) -> tuple[int, int, str | None]:
    """返回 (rows, symbols, last_dt)；分区不存在返回 (0, 0, None)。"""
    import os

    import polars as pl

    path = _partition_path(day)
    if not os.path.exists(path):
        return 0, 0, None
    df = pl.read_parquet(path, columns=["symbol", "datetime"])
    return df.height, df["symbol"].n_unique(), str(df["datetime"].max())


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default=date.today().isoformat())
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--force", action="store_true", help="即使分区已含 15:00 也重跑")
    args = ap.parse_args()
    day = args.date

    rows0, syms0, last0 = _partition_stats(day)
    if args.dry:
        print(f"[DRY] {day} rows={rows0} symbols={syms0} last={last0}", file=sys.stderr)
        return 0

    # 幂等短路：末根已到 15:00 就说明补齐过（cron 与 launchd 双路并存时不重复拉 5,538 只）
    if not args.force and last0 and last0 >= f"{day} 15:00:00":
        print(f"[SKIP] already_complete {day} last={last0}", file=sys.stderr)
        print(f"[OK] {day} rows={rows0} symbols={syms0} last={last0} delta=+0 skipped=complete")
        return 0

    # 只在收盘后跑（盘中补跑会和定时轮抢写锁，虽然幂等但没必要）
    now = datetime.now()
    if day == now.date().isoformat() and now.hour < 15:
        print(f"[SKIP] intraday ({now:%H:%M}), backfill runs after 15:00", file=sys.stderr)
        print("[OK] skipped=intraday")
        return 0

    from app.services import minute_refresh as mr
    from app.tickflow.repository import DataStore, KlineRepository

    svc = mr.MinuteRefreshService(KlineRepository(DataStore()))
    svc._run_round()  # 绕过 _gate_reason(): 直接跑一轮「全天修复」
    st = svc._state
    if st.last_error:
        print(f"[FAIL] error={st.last_error}", file=sys.stderr)
        print(f"[FAIL] {day} rows={st.last_rows} error={st.last_error}")
        return 1

    rows1, syms1, last1 = _partition_stats(day)
    print(
        f"[BACKFILL] {day} rows {rows0}->{rows1} (+{rows1 - rows0}) "
        f"symbols={syms1} last {last0}->{last1}",
        file=sys.stderr,
    )
    print(f"[OK] {day} rows={rows1} symbols={syms1} last={last1} delta=+{rows1 - rows0}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
