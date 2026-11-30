# TSP 派生镜像：在上游 GHCR 镜像上补装 mytdx Rust 连接池的 linux wheel。
#
# 为什么需要这一层：上游镜像跑 `uv run uvicorn`，应用 venv 是 /app/.venv；
# 容器内 `python -m pip` 指向系统 site-packages，装进去应用看不到。
# 必须 uv pip install 到 /app/.venv，且镜像重建后仍然存在 → 只能固化在镜像层。
#
# 用途：/app/vendor/mytdx 是纯 Python 源码（直连 7709 已可用），装上 native wheel 后
# plugins_local/mytdx/provider.py 里的 enable_native_pool() 才会真正建池
# （keep-alive + 多主站故障迁移），否则静默留单会话。
#
# 升级流程：换 wheel 文件 → docker compose build app && docker compose up -d app
FROM ghcr.io/shy3130/tick-stock-panel:latest

COPY mytdx_py-0.5.16-cp310-abi3-manylinux_2_28_aarch64.whl /tmp/
RUN uv pip install --no-deps --python /app/.venv/bin/python \
        /tmp/mytdx_py-0.5.16-cp310-abi3-manylinux_2_28_aarch64.whl \
    && rm -f /tmp/mytdx_py-*.whl \
    && /app/.venv/bin/python -c "import mytdx_native; print('mytdx_native', mytdx_native.__version__)"

# 放开盘中分钟落盘的间隔上限 120s → 600s。
# 上游这条上限是为 TickFlow 的 universe 端点设计的（每标的只回最新 3 根，间隔 >3 分钟必留缺口）；
# mytdx 走的是「每轮全量重扫当天」，间隔放慢只影响新鲜度、不丢分钟，所以可以放宽。
# 守卫：常量改名/消失时构建立即失败，避免静默失效。
RUN set -e; \
    for f in /app/app/services/minute_refresh.py /app/app/services/preferences.py; do \
        grep -qE 'INTERVAL_MAX = 120$' "$f" || { echo "guard failed: $f 里找不到 INTERVAL_MAX = 120"; exit 1; }; \
    done; \
    sed -i -E 's/^REFRESH_INTERVAL_MAX = 120$/REFRESH_INTERVAL_MAX = 600/; s/^_MINUTE_REFRESH_INTERVAL_MAX = 120$/_MINUTE_REFRESH_INTERVAL_MAX = 600/' \
        /app/app/services/minute_refresh.py /app/app/services/preferences.py; \
    grep -nE 'INTERVAL_MAX = 600' /app/app/services/minute_refresh.py /app/app/services/preferences.py
