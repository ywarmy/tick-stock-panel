"""批量请求原语：分片 + 多会话并发 + 逐项错误收集。

7709 是**单连接串行**协议，批量能力来自两个正交手段：

* **分片（chunking）** —— 一条命令本身能带多个代码时（``0x054C`` 快照、
  ``0x000F`` 股本变迁、``0x0010`` 财务），把 N 个代码切成若干请求，
  降低往返次数。
* **并发（workers）** —— 命令只能单代码时（``0x0FFC`` 资金流、逐笔、分时），
  开多个会话并行拉取。每个 worker 独占一条连接。

两者可叠加：``batch_size`` 控制每请求代码数，``workers`` 控制并发连接数。

设计取舍：批量接口**不隐藏失败**。单项失败进入 ``BatchOutcome.errors``
而不是让整批抛错——拉 300 只票时因为 1 只票失败就丢掉 299 只的结果不可接受。
需要严格语义时传 ``on_error="raise"``。
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Generic, Iterable, Iterator, Sequence, TypeVar

from .exceptions import TransportError

__all__ = [
    "BatchOutcome",
    "chunked",
    "run_batches",
    "run_parallel",
    "DEFAULT_CODE_BATCH",
    "DEFAULT_SNAPSHOT_BATCH",
    "DEFAULT_WORKERS",
]

T = TypeVar("T")

#: 一条命令单请求携带的代码数上限（保守值，服务端实际更宽松）。
DEFAULT_CODE_BATCH = 100
#: 0x054C 批量快照每请求代码数上限（服务端静默截断上限，实测 80）。
DEFAULT_SNAPSHOT_BATCH = 80
#: 默认并发连接数。1 = 纯串行，适合避免给主站压力。
DEFAULT_WORKERS = 1

#: batch_size 最小值（传 0 或负数无意义）
MIN_BATCH_SIZE = 1
#: batch_size 最大值（超过后服务端不报错，但会触发连接池排队压力）
MAX_BATCH_SIZE = 200


def _check_batch_size(batch_size: int, context: str) -> None:
    """校验 batch_size 范围，超限时抛 ValueError。"""
    if not MIN_BATCH_SIZE <= batch_size <= MAX_BATCH_SIZE:
        raise ValueError(
            f"{context} batch_size must be in {MIN_BATCH_SIZE}..{MAX_BATCH_SIZE}, got {batch_size}"
        )


def chunked(items: Sequence[T], size: int) -> Iterator[list[T]]:
    """把序列切成固定大小的块。``size <= 0`` 视为不切分。"""
    if size <= 0:
        yield list(items)
        return
    for start in range(0, len(items), size):
        yield list(items[start : start + size])


@dataclass
class BatchOutcome(Generic[T]):
    """批量结果：成功的按输入顺序排列，失败的按 key 归档。"""

    results: dict[str, T] = field(default_factory=dict)
    errors: dict[str, Exception] = field(default_factory=dict)
    order: list[str] = field(default_factory=list)

    @property
    def ok_count(self) -> int:
        return len(self.results)

    @property
    def failed_count(self) -> int:
        return len(self.errors)

    @property
    def total(self) -> int:
        return len(self.order)

    @property
    def is_complete(self) -> bool:
        return not self.errors

    def values(self) -> list[T]:
        """成功结果，按输入顺序。"""
        return [self.results[k] for k in self.order if k in self.results]

    def items(self) -> list[tuple[str, T]]:
        return [(k, self.results[k]) for k in self.order if k in self.results]

    def failed_items(self) -> list[tuple[str, Exception]]:
        return [(k, self.errors[k]) for k in self.order if k in self.errors]

    def raise_if_failed(self) -> "BatchOutcome[T]":
        """存在失败项时抛出第一个错误（保留原始类型）。"""
        for key in self.order:
            if key in self.errors:
                raise self.errors[key]
        return self

    def summary(self) -> dict[str, Any]:
        kinds: dict[str, int] = {}
        for exc in self.errors.values():
            kinds[type(exc).__name__] = kinds.get(type(exc).__name__, 0) + 1
        return {
            "total": self.total,
            "ok": self.ok_count,
            "failed": self.failed_count,
            "error_kinds": kinds,
        }


def _ordered_keys(items: Iterable[Any], key: Callable[[Any], str] | None) -> list[str]:
    names = [str(i) for i in items] if key is None else [str(key(i)) for i in items]
    # 键必须唯一：BatchOutcome 用键归档结果，重复键会静默互相覆盖。
    # 上层（QuoteClient 的 batch_*）会先对代码去重，所以这里触发即为调用方错误。
    if len(set(names)) != len(names):
        duplicates = sorted({n for n in names if names.count(n) > 1})
        raise ValueError(
            f"duplicate keys in batch input: {duplicates}. "
            "BatchOutcome 以键为唯一标识，请先去重"
        )
    return names


def run_parallel(
    items: Sequence[T],
    work: Callable[..., Any],
    *,
    workers: int = DEFAULT_WORKERS,
    key: Callable[[T], str] | None = None,
    on_error: str = "collect",
    session_factory: Callable[[], Any] | None = None,
    close_factory: Callable[[Any], None] | None = None,
) -> BatchOutcome:
    """对每项独立执行 ``work``，可选多会话并发。

    ``work`` 的调用约定：单 worker 时 ``work(item)``；多 worker 时
    ``work(item, session=<该 worker 的会话>)``。因此多 worker 场景下
    ``work`` 必须接受 ``session`` 关键字参数（见 ``QuoteClient._batch_*``）。

    :param workers: 并发数。``1`` 时用当前线程串行（不建额外会话）。
    :param session_factory: ``workers > 1`` 时用来为每个 worker 造一条独立会话。
        为 ``None`` 时退化为串行。
    :param close_factory: 关闭 ``session_factory`` 造出的会话。
    :param on_error: ``"collect"`` 收集错误继续；``"raise"`` 首个错误即抛出。
    """
    keys = _ordered_keys(items, key)
    outcome: BatchOutcome = BatchOutcome(order=keys)
    if not items:
        return outcome

    def record(item: T, name: str) -> None:
        try:
            outcome.results[name] = work(item)
        except Exception as exc:  # noqa: BLE001 — 批量语义要求逐项隔离
            if on_error == "raise":
                raise
            outcome.errors[name] = exc

    effective_workers = max(1, workers)
    if effective_workers == 1 or session_factory is None or close_factory is None:
        for item, name in zip(items, keys):
            record(item, name)
        return outcome

    lock = threading.Lock()
    # 每个 worker 一条会话，用队列把任务派发出去，避免为每项建连。
    buckets: list[list[tuple[T, str]]] = [[] for _ in range(effective_workers)]
    for index, pair in enumerate(zip(items, keys)):
        buckets[index % effective_workers].append(pair)

    def worker(bucket: list[tuple[T, str]]) -> None:
        if not bucket:
            return
        session = session_factory()
        try:
            for item, name in bucket:
                try:
                    value = work(item, session=session)
                except Exception as exc:  # noqa: BLE001
                    if on_error == "raise":
                        raise
                    with lock:
                        outcome.errors[name] = exc
                else:
                    with lock:
                        outcome.results[name] = value
        finally:
            close_factory(session)

    with ThreadPoolExecutor(max_workers=effective_workers) as pool:
        futures = [pool.submit(worker, bucket) for bucket in buckets]
        for future in futures:
            future.result()  # on_error="raise" 时把异常带回主线程
    return outcome


def run_batches(
    items: Sequence[T],
    work: Callable[..., Any],
    *,
    batch_size: int = DEFAULT_CODE_BATCH,
    workers: int = DEFAULT_WORKERS,
    key: Callable[[T], str] | None = None,
    on_error: str = "collect",
    split_on_error: bool = True,
    session_factory: Callable[[], Any] | None = None,
    close_factory: Callable[[Any], None] | None = None,
) -> BatchOutcome:
    """分片执行：把 ``items`` 切成 ``batch_size`` 大小的块，对每块调一次 ``work``。

    ``work`` 调用约定同 :func:`run_parallel`：单 worker 时 ``work(chunk)``，
    多 worker 时 ``work(chunk, session=<该 worker 的会话>)``。

    ``work`` 返回的列表会按块内顺序摊平进 ``results``。

    :param split_on_error: 整块失败时**二分重试**，把坏代码从好代码里隔离出来。
        默认开启：拉 100 只票时 1 只停牌不会让另外 99 只一起失败。
        块内只剩 1 项仍失败时才真正记错误。``on_error="raise"`` 时忽略本项。

    :raises ValueError: ``batch_size`` 不在 ``MIN_BATCH_SIZE..MAX_BATCH_SIZE``
        （1..200）内——防止误传大值把连接池打满。
    """
    _check_batch_size(batch_size, "run_batches")
    keys = _ordered_keys(items, key)
    outcome: BatchOutcome = BatchOutcome(order=keys)
    if not items:
        return outcome

    def one(
        chunk: list[T], names: list[str], session: Any = None
    ) -> None:
        call = (lambda c: work(c)) if session is None else (lambda c: work(c, session=session))
        try:
            produced = call(chunk)
        except Exception as exc:  # noqa: BLE001
            if on_error == "raise":
                raise
            if split_on_error and len(chunk) > 1:
                mid = len(chunk) // 2
                one(chunk[:mid], names[:mid], session)
                one(chunk[mid:], names[mid:], session)
                return
            for name in names:
                outcome.errors[name] = exc
            return
        produced = list(produced) if produced is not None else []
        for index, name in enumerate(names):
            if index < len(produced):
                outcome.results[name] = produced[index]
            else:
                outcome.errors[name] = TransportError(
                    f"response missing record {index} for {name}"
                )

    chunks = list(chunked(list(items), batch_size))
    chunk_keys = list(chunked(keys, batch_size))

    effective_workers = max(1, workers)
    if effective_workers == 1 or session_factory is None or close_factory is None:
        for chunk, names in zip(chunks, chunk_keys):
            one(chunk, names)
        return outcome

    buckets = [
        list(zip(chunks[i::effective_workers], chunk_keys[i::effective_workers]))
        for i in range(effective_workers)
    ]
    lock = threading.Lock()

    def worker(bucket: list[tuple[list[T], list[str]]]) -> None:
        if not bucket:
            return
        session = session_factory()
        try:
            for chunk, names in bucket:
                with lock:
                    one(chunk, names, session)
        finally:
            close_factory(session)

    with ThreadPoolExecutor(max_workers=effective_workers) as pool:
        futures = [pool.submit(worker, bucket) for bucket in buckets]
        for future in futures:
            future.result()
    return outcome
