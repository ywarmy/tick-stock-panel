"""TSP 容器内 mytdx 连接池自检（跑在容器内，uv run python /tmp/mytdx_pool_check.py）。

用途：确认 /app/.venv 里装的是哪个 native 版本、插件是否真的走 Rust 池。
调用方：scripts_local/update_tsp.sh 第 7 步。
"""
import sys
import time

sys.path.insert(0, "/app")
from app.plugins.mytdx import provider as P  # noqa: E402

import mytdx_native  # noqa: E402

print("mytdx_native:", mytdx_native.__version__)
print("direct module:", bool(P._direct), "| err:", P._direct_err)

t0 = time.time()
P._call(lambda c: c.get_snapshot(["sh600519", "sz000001"], return_missing=True))
print("first call %.0fms (含建池)" % ((time.time() - t0) * 1000))

t0 = time.time()
P._call(lambda c: c.get_snapshot(["sh600519", "sz000001"], return_missing=True))
print("second call %.0fms" % ((time.time() - t0) * 1000))

t0 = time.time()
P._call(lambda c: c.get_depth(["sh600519", "sz000001"]))
print("depth call %.0fms" % ((time.time() - t0) * 1000))

c = P._client
pool = getattr(c, "_native_pool", None)
print("pool built:", pool is not None, "| pending:", getattr(c, "_native_pool_pending", None))
if pool is not None:
    print("pool size:", pool.pool_size(), "| hosts:", sorted(set(map(str, pool.connected_hosts()))))
print("depth source:", getattr(c, "last_depth_source", "?"), "| hits:", getattr(c, "depth_pool_hits", 0))
