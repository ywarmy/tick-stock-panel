"""0x0547 增量刷新的**轮询器**（pull 循环的默认实现）。

库里 `get_depth(codes, cursors)` 只负责一问一答；真正难写对的是**水位（cursor）的生命周期**
和「没返回 == 没变化」这条语义。这些东西每个使用方都会重写一遍，且极易写错：

* 把「本轮 0 条」记成失败 → 缩量时段/午休必被判定为源故障（实测 3 轮后就重连）；
* 把 cursor 持久化后跨日复用 → 次日开盘 `update_time` 数值变小，服务端永远回 0 条（静默）；
* 单批超过 100 只 → 服务端**静默截断**（少给数据，不报错）。

`PullPoller` 把这三件事收敛成默认行为，使用方只需要提供「代码池」和「收到变化的回调」。

典型用法（不启动线程，自己控制节奏）::

    from mytdx import QuoteClient, PullPoller

    with QuoteClient() as c:
        poller = PullPoller.for_client(c, interval=3.0)
        poller.set_codes(["sh600519", "sz000001"])
        result = poller.poll_once()          # 首轮 cursor=0 → 全量
        for rec in result.records:
            print(rec.code, rec.last_price)

常驻线程 + 变化回调::

    poller = PullPoller.for_client(c, on_change=lambda res: handle(res.records))
    poller.set_codes(codes)
    poller.start()          # 后台线程，interval 秒一轮
    ...
    poller.stop()

设计约束：

* **不做降级**。0x0547 抛异常时 `poll_once()` 不会自己改走 `get_snapshot`——那是策略，
  留给调用方（本地系统是「当轮回落 0x054c」）。这里只把错误记进 `stats()` 并返回 `ok=False`。
* **不缓存价格**。只回传记录，历史/最新值的保存由调用方决定（不同系统契约不同）。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Sequence

from .exceptions import MytdxError
from .tier4 import MAX_DEPTH_CODES

__all__ = ["PullPoller", "PullResult", "default_active_session", "split_batches"]


# ---------------------------------------------------------------- 交易时段


def default_active_session(now: time.struct_time | None = None) -> bool:
    """A 股**连续竞价**时段：工作日 09:15–11:30 / 13:00–15:05（本地时区）。

    只用于判断「全池零记录是否可疑」。午休/收盘后服务端本就不推变化，
    把零记录当故障会导致每轮误报 + 永久退化到全量请求。
    非 A 股使用方传自己的 `is_active_session` 覆盖即可。
    """
    lt = now or time.localtime()
    if lt.tm_wday >= 5:
        return False
    hm = lt.tm_hour * 100 + lt.tm_min
    return (915 <= hm <= 1130) or (1300 <= hm <= 1505)


def split_batches(codes: Sequence[str], batch: int = MAX_DEPTH_CODES) -> list[list[str]]:
    """按单批上限切分（超限服务端静默截断，必须自己切）。"""
    if batch <= 0:
        raise ValueError(f"batch 必须为正，got {batch}")
    return [list(codes[i:i + batch]) for i in range(0, len(codes), batch)]


# ---------------------------------------------------------------- 结果


@dataclass
class PullResult:
    """一轮 poll 的结果。

    :param records: 本轮服务端返回的记录（增量语义下 = 有变化的代码）
    :param ok: 请求是否成功（**有变化无变化都算成功**，只有异常/自检失败为 False）
    :param error: 失败原因（`ok=True` 时为空串）
    :param suspended: 连续竞价里全池零记录触发的自检（≠ 失败，只是提示检查订阅）
    """

    records: list = field(default_factory=list)
    ok: bool = True
    error: str = ""
    suspended: bool = False

    @property
    def changed_codes(self) -> list[str]:
        out = []
        for rec in self.records:
            mid = getattr(rec, "market_id", None)
            code = str(getattr(rec, "code", ""))
            if mid is None or not code:
                continue
            if mid not in (0, 1, 2):        # 未知市场（指数/扩展市场）不属于 A 股代码池
                continue
            out.append(("sz", "sh", "bj")[mid] + code)
        return out


# ---------------------------------------------------------------- 轮询器


class PullPoller:
    """0x0547 增量刷新轮询器（水位维护 + 语义守卫）。

    :param fetch: ``fetch(codes, cursors) -> list[record]``；通常就是
        ``client.get_depth``。抽成可调用对象是为了让消费方能注入连接池/网关/假实现。
    :param interval: 轮询间隔（秒），仅 `start()` 使用。
    :param batch: 单批上限，默认 100（`MAX_DEPTH_CODES`）。
    :param is_active_session: ``() -> bool``，判断是否连续竞价；默认 A 股时段。
    :param quiet_limit: 连续竞价下连续多少轮零记录算「可疑」，默认 20（3s×20=60s）。
    :param on_change: ``callback(result)``，仅在 `records` 非空且 `ok` 时调用。
    :param clock: 时间源（测试用）。
    :param localtime: 本地时间函数（测试用）。
    """

    def __init__(
        self,
        fetch: Callable[[list[str], dict[str, int]], Iterable[Any]],
        *,
        interval: float = 3.0,
        batch: int = MAX_DEPTH_CODES,
        is_active_session: Callable[[], bool] | None = None,
        quiet_limit: int = 20,
        on_change: Callable[[PullResult], None] | None = None,
        clock: Callable[[], float] = time.time,
        localtime: Callable[[], time.struct_time] = time.localtime,
    ) -> None:
        if batch < 1:
            raise ValueError(f"batch 必须 ≥ 1，got {batch}")
        if quiet_limit < 1:
            raise ValueError(f"quiet_limit 必须 ≥ 1，got {quiet_limit}")
        self._fetch = fetch
        self._interval = float(interval)
        self._batch = int(batch)
        self._is_active = is_active_session or (lambda: default_active_session(self._localtime()))
        self._quiet_limit = int(quiet_limit)
        self._on_change = on_change
        self._clock = clock
        self._localtime = localtime

        self._lock = threading.RLock()
        self._codes: list[str] = []
        self._cursors: dict[str, int] = {}
        self._cursor_day: str = ""
        self._quiet_rounds = 0
        self._ok_rounds = 0
        self._miss_rounds = 0
        self._suspected = 0
        self._last_error = ""
        self._last_round_ts = 0.0
        self._change_event = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------ 构造

    @classmethod
    def for_client(cls, client: Any, **kwargs: Any) -> "PullPoller":
        """用 `QuoteClient.get_depth` 作为取数实现。"""
        return cls(lambda codes, cursors: client.get_depth(codes, cursors), **kwargs)

    # ------------------------------------------------------------ 代码池

    def set_codes(self, codes: Iterable[str]) -> int:
        """设置/替换代码池（带市场前缀，如 ``sh600519``）。返回池大小。

        池变化不会动 cursor：**已在池里的代码保留水位**（增量连续），新增代码首轮
        拿全量（cursor=0），移除的代码其水位一并丢弃。
        """
        new = [str(c) for c in codes]
        bad = [c for c in new if not (len(c) == 8 and c[:2] in ("sh", "sz", "bj") and c[2:].isdigit())]
        if bad:
            raise ValueError(f"代码必须形如 sh600519（带前缀 + 6 位数字），收到: {bad[:5]}")
        with self._lock:
            self._codes = new
            keep = set(new)
            self._cursors = {k: v for k, v in self._cursors.items() if k in keep}
            return len(new)

    @property
    def codes(self) -> list[str]:
        with self._lock:
            return list(self._codes)

    def reset_cursors(self) -> None:
        """清空水位（下次全量）。跨日、或怀疑水位异常时调用。"""
        with self._lock:
            self._cursors.clear()
            self._quiet_rounds = 0

    # ------------------------------------------------------------ 单轮

    def poll_once(self) -> PullResult:
        """跑一轮：维护水位 → 取数 → 更新统计。不抛异常（错误进 `result.error`）。"""
        with self._lock:
            codes = list(self._codes)
        if not codes:
            return PullResult(records=[], ok=True)

        self._roll_day()
        try:
            with self._lock:
                cursors = dict(self._cursors)
            records: list = []
            for chunk in split_batches(codes, self._batch):
                got = self._fetch(chunk, cursors)
                if got:
                    records.extend(got)
        except Exception as exc:                      # noqa: BLE001
            # 取数失败一律记账返回：轮询器不能因为一次网络抖动把调用方打崩。
            # MytdxError 是协议/连接类，其余（RuntimeError/ValueError/网关自定义）同样处理。
            return self._fail(f"{type(exc).__name__}: {exc}")

        self._advance(records)
        result = PullResult(records=records, ok=True)
        self._account(result)
        if records and self._on_change is not None:
            try:
                self._on_change(result)
            except Exception:                          # noqa: BLE001 - 回调故障不影响轮询
                pass
        return result

    def _roll_day(self) -> None:
        """跨日清空水位：`update_time` 是 HHMMSS，次日数值变小 → 旧水位会让服务端永远回 0 条。"""
        day = time.strftime("%Y%m%d", self._localtime())
        with self._lock:
            if self._cursor_day and self._cursor_day != day:
                self._cursors.clear()
                self._quiet_rounds = 0
            self._cursor_day = day

    def _advance(self, records: Iterable[Any]) -> None:
        with self._lock:
            for rec in records:
                mid = getattr(rec, "market_id", None)
                code = str(getattr(rec, "code", "") or "")
                if mid not in (0, 1, 2) or not code:
                    continue
                ts = int(getattr(rec, "update_time_raw", 0) or 0)
                key = ("sz", "sh", "bj")[mid] + code
                if ts > self._cursors.get(key, 0):      # 单调推进，防乱序回退
                    self._cursors[key] = ts

    def _account(self, result: PullResult) -> None:
        now = self._clock()
        with self._lock:
            self._ok_rounds += 1
            self._last_round_ts = now
            # 零记录只在连续竞价里才可疑（午休/收盘服务端本来就不推）
            if result.records or not self._is_active():
                self._quiet_rounds = 0
            else:
                self._quiet_rounds += 1
                if self._quiet_rounds >= self._quiet_limit:
                    # 自检一次即止：不清零会让后续每轮都重复触发
                    self._quiet_rounds = 0
                    self._suspected += 1
                    result.suspended = True
                    self._last_error = "no_records_in_active_session"
        if result.records:
            self._change_event.set()

    def _fail(self, error: str) -> PullResult:
        with self._lock:
            self._miss_rounds += 1
            self._last_error = error
            self._last_round_ts = self._clock()
        return PullResult(records=[], ok=False, error=error)

    # ------------------------------------------------------------ 常驻循环

    def start(self) -> None:
        """后台线程常驻（interval 秒一轮）。重复调用无副作用。"""
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, name="mytdx-pull", daemon=True)
            self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """停止后台线程并等待退出。"""
        self._stop.set()
        th = self._thread
        if th and th.is_alive():
            th.join(timeout=timeout)

    def _loop(self) -> None:
        while not self._stop.is_set():
            t0 = self._clock()
            self.poll_once()                            # 错误已记账，不抛
            wait = self._interval - (self._clock() - t0)
            if wait > 0 and self._stop.wait(wait):
                break

    def wait_for_change(self, timeout: float) -> bool:
        """等待「有记录」事件：已挂起的变更立即返回 True，否则最多等 timeout。

        语义是**消费式**的：返回 True 即表示这次把已知变更消费掉了；调用方拿到 True
        后应立刻取自己的最新数据（`on_change` 已把记录交过一次，这里只是节奏信号）。
        """
        if self._change_event.is_set():
            self._change_event.clear()
            return True
        fired = self._change_event.wait(timeout)
        self._change_event.clear()
        return fired

    # ------------------------------------------------------------ 观测

    def stats(self) -> dict:
        with self._lock:
            return {
                "codes": len(self._codes),
                "cursors": len(self._cursors),
                "ok_rounds": self._ok_rounds,
                "miss_rounds": self._miss_rounds,
                "quiet_rounds": self._quiet_rounds,
                "suspended": self._suspected,
                "last_error": self._last_error,
                "last_round_ts": self._last_round_ts,
                "interval": self._interval,
                "batch": self._batch,
                "running": bool(self._thread and self._thread.is_alive()),
            }
