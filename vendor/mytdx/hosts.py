"""主站延迟探测与排名持久化。

排名缓存：``~/.hermes/data/mytdx/tdx_server_ranking.json``
（可用 ``MYTDX_RANKING_PATH`` 环境变量覆盖）。

用法::

    from mytdx import load_ranking, rank_hosts_from_cache, refresh_server_ranking

    # 冷启动（不联网）：直接用上次排名重排候选列表
    servers = rank_hosts_from_cache([f"{h}:{p}" for h, p in load_servers()])

    # 手动刷新排名（联网探测全部候选）
    results = refresh_server_ranking()

::

    # connect_any 默认自动用排名；可强制刷新
    session = connect_any(probe=True)   # 先探测再连接（首次启动用）
    session = connect_any()             # 直接用缓存排名（日常）
"""

from __future__ import annotations

import json
import os
import socket
import time
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from typing import Any

RANKING_SCHEMA_VERSION = 1
DEFAULT_PROBE_TIMEOUT = 1.2   # 秒；比 connect 超时短，避免阻塞启动
DEFAULT_PROBE_WORKERS = 16
_WRITE_LOCK = Lock()


# ---------------------------------------------------------------------------
# 数据结构
# ---------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class HostProbeResult:
    """单台主站探测结果。"""
    host: str
    ok: bool
    latency_ms: float | None = None
    error: str | None = None


# ---------------------------------------------------------------------------
# 路径
# ---------------------------------------------------------------------------

def ranking_path() -> Path:
    """排名缓存文件路径。优先读 MYTDX_RANKING_PATH，否则 ~/.hermes/data/mytdx/。"""
    override = os.environ.get("MYTDX_RANKING_PATH")
    if override:
        return Path(override).expanduser()
    return Path.home() / ".hermes" / "data" / "mytdx" / "tdx_server_ranking.json"


# ---------------------------------------------------------------------------
# 读缓存（零网络）
# ---------------------------------------------------------------------------

def load_ranking() -> dict[str, Any] | None:
    """读上次保存的排名文件；不存在或格式异常返回 None。"""
    path = ranking_path()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return None
    if not isinstance(data, dict) or data.get("schema_version") != RANKING_SCHEMA_VERSION:
        return None
    return data


def rank_hosts_from_cache(candidates: list[str]) -> list[str]:
    """用缓存排名重排 candidates；新候选按原序附在末尾。

    candidates 形如 ``["1.2.3.4:7709", ...]``。无缓存时返回原序。
    """
    ranking = load_ranking()
    if not ranking:
        return list(candidates)
    records: list[dict[str, Any]] = ranking.get("hosts", [])
    if not isinstance(records, list):
        return list(candidates)
    cand_set = set(candidates)
    cached = [
        rec["host"] for rec in records
        if isinstance(rec, dict) and rec.get("host") in cand_set
    ]
    cached_set = set(cached)
    fresh = [h for h in candidates if h not in cached_set]
    return cached + fresh


# ---------------------------------------------------------------------------
# 单台探测
# ---------------------------------------------------------------------------

def probe_host(host: str, *, timeout: float = DEFAULT_PROBE_TIMEOUT) -> HostProbeResult:
    """TCP 连接测时（不发握手帧，最小开销）。

    host 支持 ``"ip:port"`` 或 ``"ip"``（默认 7709）。
    """
    if ":" in host:
        addr, port_str = host.rsplit(":", 1)
        try:
            port = int(port_str)
        except ValueError:
            return HostProbeResult(host, False, error="InvalidPort")
    else:
        addr, port = host, 7709
    started = time.perf_counter()
    try:
        with socket.create_connection((addr, port), timeout=timeout):
            latency_ms = round((time.perf_counter() - started) * 1000.0, 2)
            return HostProbeResult(host, True, latency_ms=latency_ms)
    except OSError as exc:
        return HostProbeResult(host, False, error=type(exc).__name__)


# ---------------------------------------------------------------------------
# 持久化
# ---------------------------------------------------------------------------

def _persist_results(candidates: list[str], results: list[HostProbeResult]) -> None:
    """把探测结果原子写入排名文件。"""
    probed_at = datetime.now(timezone.utc).isoformat()
    result_by_host: dict[str, HostProbeResult] = {r.host: r for r in results}

    # 保留旧缓存里本次没探到的 hosts
    prev = load_ranking()
    prev_by_host: dict[str, dict[str, Any]] = {}
    if prev:
        for rec in prev.get("hosts", []):
            if isinstance(rec, dict) and "host" in rec:
                prev_by_host[rec["host"]] = rec

    reachable = sorted(
        (r for r in results if r.ok),
        key=lambda r: r.latency_ms if r.latency_ms is not None else float("inf"),
    )
    reachable_hosts = [r.host for r in reachable]
    reachable_set = set(reachable_hosts)
    # 顺序：可达的（快→慢）→ 不可达的（按候选原序）→ 旧缓存新增
    all_hosts = reachable_hosts + [h for h in candidates if h not in reachable_set]
    for host in prev_by_host:
        if host not in all_hosts:
            all_hosts.append(host)

    records: list[dict[str, Any]] = []
    for rank, host in enumerate(all_hosts, start=1):
        result = result_by_host.get(host)
        prior = prev_by_host.get(host, {})
        if result is not None and result.ok:
            records.append({
                "host": host, "rank": rank, "ok": True,
                "latency_ms": result.latency_ms,
                "last_probe_at": probed_at,
                "last_success_at": probed_at,
                "last_success_latency_ms": result.latency_ms,
                "consecutive_failures": 0,
            })
        elif result is not None:
            prior_failures = prior.get("consecutive_failures", 0)
            if not isinstance(prior_failures, int) or prior_failures < 0:
                prior_failures = 0
            records.append({
                "host": host, "rank": rank, "ok": False,
                "latency_ms": None,
                "error": result.error,
                "last_probe_at": probed_at,
                "last_success_at": prior.get("last_success_at"),
                "last_success_latency_ms": prior.get("last_success_latency_ms"),
                "consecutive_failures": prior_failures + 1,
            })
        else:
            records.append({**prior, "host": host, "rank": rank})

    payload: dict[str, Any] = {
        "schema_version": RANKING_SCHEMA_VERSION,
        "updated_at": probed_at,
        "hosts": records,
    }
    path = ranking_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(path)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def probe_hosts(
    candidates: list[str],
    *,
    timeout: float = DEFAULT_PROBE_TIMEOUT,
    max_workers: int = DEFAULT_PROBE_WORKERS,
    persist: bool = True,
) -> list[HostProbeResult]:
    """并发探测全部候选主站；默认持久化排名。

    :param candidates: 形如 ``["1.2.3.4:7709", ...]``
    :param persist: 是否写盘（测试 / 临时探测可设 False）
    :return: 全部探测结果（含失败）
    """
    if not candidates:
        return []
    worker_count = min(max(1, int(max_workers)), len(candidates))
    results: list[HostProbeResult] = []
    with ThreadPoolExecutor(max_workers=worker_count, thread_name_prefix="mytdx-probe") as pool:
        futures = [pool.submit(probe_host, h, timeout=timeout) for h in candidates]
        for fut in as_completed(futures):
            results.append(fut.result())
    if persist:
        try:
            with _WRITE_LOCK:
                _persist_results(candidates, results)
        except OSError as exc:
            warnings.warn(
                f"mytdx: 无法持久化主站排名: {exc}",
                RuntimeWarning,
                stacklevel=2,
            )
    return results


def refresh_server_ranking(
    candidates: list[str] | None = None,
    *,
    timeout: float = DEFAULT_PROBE_TIMEOUT,
    max_workers: int = DEFAULT_PROBE_WORKERS,
) -> list[HostProbeResult]:
    """探测并持久化全部候选主站。

    传 None 时读 tdx_server.json 全表。
    返回按排名顺序（最快优先）的结果列表。
    """
    if candidates is None:
        from .session import load_servers
        candidates = [f"{h}:{p}" for h, p in load_servers(False)]
    results = probe_hosts(candidates, timeout=timeout, max_workers=max_workers, persist=True)
    by_host = {r.host: r for r in results}
    ordered = rank_hosts_from_cache(candidates)
    return [by_host[h] for h in ordered if h in by_host]
