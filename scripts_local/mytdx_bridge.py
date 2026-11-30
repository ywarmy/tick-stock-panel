#!/usr/bin/env python
"""mytdx → HTTP 桥(只给容器内的 TSP 面板用)。

为什么需要桥:mytdx 的 native wheel 是 `cp310-abi3-macosx_11_0_arm64`(只有 macOS 版),
linux 容器里装不了;所以能力留在宿主机,用最薄的一层 HTTP 暴露出去。

端点(全部 GET, 返回 JSON):
  /health                                 → 版本/连接池
  /snapshot?codes=600519.SH,000001.SZ      → TSP realtime 契约(list[dict])
  /depth5?codes=...                        → {symbol: {bid_prices,bid_volumes,ask_prices,ask_volumes,timestamp}}
  /minute?codes=...&start=YYYY-MM-DD&end=YYYY-MM-DD&freq=1m → [{symbol,datetime,open,high,low,close,volume,amount}]

启动: python3 mytdx_bridge.py --port 17801 --host 0.0.0.0
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HERMES_SCRIPTS = os.path.expanduser("~/.hermes/scripts")
if HERMES_SCRIPTS not in sys.path:
    sys.path.insert(0, HERMES_SCRIPTS)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] bridge: %(message)s")
log = logging.getLogger("mytdx_bridge")

_gw = None


def gw():
    """进程内单例网关(懒建池)。"""
    global _gw
    if _gw is None:
        from mytdx_gateway import gateway
        _gw = gateway()
    return _gw


# ---------- 符号转换 ----------
_SUFFIX_TO_MKT = {"SH": "sh", "SZ": "sz", "BJ": "bj"}


def to_tdx(symbol: str) -> str:
    """600519.SH → sh600519；已是 sh600519 原样返回。"""
    s = (symbol or "").strip()
    if not s:
        return ""
    if s[:2].lower() in ("sh", "sz", "bj"):
        return s.lower()
    code, _, suf = s.partition(".")
    return f"{_SUFFIX_TO_MKT.get(suf.upper(), 'sz')}{code}"


def to_tsp(code: str, market_id: int | None = None) -> str:
    """sh600519 → 600519.SH（market_id: 0=sz 1=sh 2=bj）。"""
    c = (code or "").strip().lower()
    if len(c) > 2 and c[:2] in ("sh", "sz", "bj"):
        return f"{c[2:]}.{c[:2].upper()}"
    suf = {0: "SZ", 1: "SH", 2: "BJ"}.get(market_id if market_id is not None else -1)
    return f"{c}.{suf}" if suf else c


def _time_raw_to_ms(time_raw: int) -> int:
    """mytdx time_raw(如 15152965 = 15:15:29.65) → 当日北京时间的 epoch ms。"""
    try:
        raw = int(time_raw)
    except (TypeError, ValueError):
        return int(time.time() * 1000)
    s = f"{raw:08d}"
    try:
        h, mi, sec = int(s[0:2]), int(s[2:4]), int(s[4:6])
        ms = int(s[6:8]) * 10 if len(s) >= 8 else 0
        if not (0 <= h <= 23 and 0 <= mi <= 59 and 0 <= sec <= 59):
            raise ValueError(f"time_raw out of range: {raw}")
        now = datetime.now()
        dt = now.replace(hour=h, minute=mi, second=sec, microsecond=ms * 1000)
    except (ValueError, TypeError):
        # 部分代码(指数/异常码)的 time_raw 不可解析 → 用当前时刻, 不让整批 500
        return int(time.time() * 1000)
    if dt.timestamp() > time.time() + 3600:  # 服务器给的日期比今天晚 = 用昨天
        dt -= timedelta(days=1)
    return int(dt.timestamp() * 1000)


# ---------- 能力实现 ----------
def snapshot(codes: list[str]) -> list[dict]:
    """0x054c 快照 → TSP realtime 契约。

    服务端单次上限 80 只（超限**静默截断**，不报错），>80 按 80 分片串行。
    不用 get_snapshot_batch：它的 split_on_error 会把「响应缺码(停牌/退市)」当异常二分重试，
    1,600 只实测从 20 次请求膨胀到 110 次（2.4s vs 0.5s），且 workers>1 内部 `with lock` 串行无效。
    走 return_missing=True 才是 20 次请求、缺码以显式 missing 返回。
    """
    if not codes:
        return []
    tdx_codes = [to_tdx(c) for c in codes]
    snaps: list = []
    for i in range(0, len(tdx_codes), 80):
        # mytdx_gateway.quotes.get_snapshots 内部已用 return_missing=True，只返回部分快照列表
        snaps.extend(gw().quotes.get_snapshots(tdx_codes[i:i + 80]) or [])
    out: list[dict] = []
    for s in snaps or []:
        last = getattr(s, "last_price", None)
        prev = getattr(s, "pre_close_price", None)
        if last is None and prev is None:
            continue
        change_amount = (last - prev) if (last is not None and prev is not None) else None
        change_pct = (change_amount / prev) if (change_amount is not None and prev) else None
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
            "change_pct": change_pct,
            "change_amount": change_amount,
            "amplitude": None,
            "turnover_rate": None,
            "timestamp": _time_raw_to_ms(getattr(s, "time_raw", 0)),
            "session": None,
        })
    return out


def depth5(codes: list[str]) -> dict[str, dict]:
    """0x0547 五档(严格超集, 5 档买卖盘) → TSP depth5 契约。"""
    if not codes:
        return {}
    tdx_codes = [to_tdx(c) for c in codes]
    cursors = {c: 0 for c in tdx_codes}
    records = gw().quotes.get_depth(tdx_codes, cursors)
    out: dict[str, dict] = {}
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


def minute(codes: list[str], start: str | None, end: str | None, freq: str = "1m") -> list[dict]:
    """1m K → TSP minute 契约(symbol/datetime 北京时间 naive/ohlcv/volume 手/amount 元)。"""
    if not codes:
        return []
    if freq not in ("1m", "1"):
        return []
    def _bound(value: str | None, end_of_day: bool):
        if not value:
            return None
        dt = datetime.fromisoformat(value)
        if len(value) <= 10:  # 只给日期 → 补到当天 00:00 / 23:59:59
            dt = dt.replace(hour=23, minute=59, second=59) if end_of_day else dt
        return dt

    start_dt = _bound(start, False) or (datetime.now() - timedelta(days=5))
    end_dt = _bound(end, True) or datetime.now()
    span_days = max(1, (end_dt.date() - start_dt.date()).days + 1)
    out: list[dict] = []
    for c in codes:
        try:
            bars = _fetch_1m_bars(c, start_dt.date())
        except Exception as e:  # noqa: BLE001 — 单只失败不影响其它
            log.warning("minute %s failed: %s", c, e)
            continue
        for bar in bars:
            dt = getattr(bar, "time", None)
            if dt is None:
                continue
            if hasattr(dt, "tzinfo") and dt.tzinfo is not None:
                dt = dt.replace(tzinfo=None)
            if not (start_dt <= dt <= end_dt):
                continue
            out.append({
                "symbol": c,
                "datetime": dt.strftime("%Y-%m-%d %H:%M:%S"),
                "open": getattr(bar, "open", None),
                "high": getattr(bar, "high", None),
                "low": getattr(bar, "low", None),
                "close": getattr(bar, "close", None),
                "volume": getattr(bar, "volume_lots", None),
                "amount": getattr(bar, "amount", None),
            })
    return out


_1M_PAGE = 800      # mytdx 硬上限: 单次 count ≤ 800(≈3.3 个交易日)
_1M_MAX_PAGES = 80  # 安全上限, 防上游计数异常时死循环


def _fetch_1m_bars(code: str, want_from):
    """向前翻页取 1m bar, 直到覆盖 want_from 那一天或取完(mytdx 单次上限 800)。"""
    collected: list = []
    offset = 0
    for _ in range(_1M_MAX_PAGES):
        series = gw().bars.get(to_tdx(code), period="1m", count=_1M_PAGE, start=offset)
        batch = list(getattr(series, "bars", []) or [])
        if not batch:
            break
        collected = batch + collected
        first_time = getattr(batch[0], "time", None)
        if first_time is None or first_time.date() <= want_from:
            break
        offset += len(batch)
    return collected


# ---------- HTTP ----------
class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # 静音默认 access log
        log.debug("%s - %s", self.address_string(), fmt % args)

    def _send(self, payload, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        q = parse_qs(parsed.query)
        codes = [c.strip() for c in (q.get("codes", [""])[0] or "").split(",") if c.strip()]
        self._dispatch(parsed.path, codes, q)

    def do_POST(self) -> None:  # noqa: N802
        """POST JSON 体: {"codes":[...], "start":"", "end":"", "freq":"1m"}。

        全市场 5,100 只走 GET query 会超过 URL 长度上限, 必须用 POST。
        """
        parsed = urlparse(self.path)
        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}") if n else {}
        except Exception as e:  # noqa: BLE001
            return self._send({"error": f"bad json: {e}"}, 400)
        raw = body.get("codes") or []
        if isinstance(raw, str):
            raw = raw.split(",")
        codes = [str(c).strip() for c in raw if str(c).strip()]
        q = {k: [str(v)] for k, v in body.items() if k != "codes"}
        self._dispatch(parsed.path, codes, q)

    def _dispatch(self, path: str, codes: list[str], q: dict) -> None:
        try:
            if path == "/health":
                stats = {}
                try:
                    stats = gw().stats()
                except Exception as e:  # noqa: BLE001
                    stats = {"error": str(e)}
                return self._send({"ok": True, "ts": int(time.time()),
                                   "version": stats.get("version"),
                                   "pool_built": stats.get("pool_built"),
                                   "pool_size": stats.get("pool_size")})
            if path == "/snapshot":
                return self._send(snapshot(codes))
            if path == "/depth5":
                return self._send(depth5(codes))
            if path == "/minute":
                return self._send(minute(codes, q.get("start", [None])[0],
                                         q.get("end", [None])[0], q.get("freq", ["1m"])[0]))
            return self._send({"error": "not found"}, 404)
        except Exception as e:  # noqa: BLE001 — 桥不做业务兜底, 明确报错给插件
            log.warning("request %s failed: %s", path, e)
            return self._send({"error": f"{type(e).__name__}: {e}"}, 500)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=17801)
    args = ap.parse_args()
    gw()  # 预建网关(惰性建池)
    log.info("listening on %s:%d", args.host, args.port)
    ThreadingHTTPServer((args.host, args.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
