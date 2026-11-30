# 本机部署说明 (TSP / tick-stock-panel)

> 本仓库 = **上游 `shy3130/tick-stock-panel` 的 fork + 本地覆盖层**。
> 覆盖层全部是新增文件（插件 / 派生镜像 / 运维脚本 / 文档），上游源码零修改 ——
> 唯一的构建期补丁写在 `docker-mytdx/Dockerfile` 里，带失败守卫。上游文档见 `docs/deployment.md`。

## 1. 运行形态

| 项 | 值 |
|---|---|
| 目录 | `~/Projects/tick-stock-panel` |
| 编排 | `docker compose`（`docker-compose.override.yml` 换派生镜像） |
| 基础镜像 | `ghcr.io/shy3130/tick-stock-panel:latest` |
| 派生镜像 | `tickflow-stock-panel:mytdx-0.5.16`（基础镜像 + mytdx linux wheel + 分钟间隔上限放宽） |
| 容器 | `TickFlow_Stock_Panel` |
| 端口 | `3018`（`http://localhost:3018`） |
| 数据 | `./data` → 容器 `/app/data`（Parquet + DuckDB，单容器零外部库） |
| 本机 K 线 | `${HOSTKLINE_DIR:-$HOME/.hermes/data/kline}` → `/hostkline:ro` |
| 内置 | FastAPI + 前端 dist（单进程，无需 node/python 本机环境） |

## 2. 首次安装（新机器）

```bash
git clone https://github.com/ywarmy/tick-stock-panel.git ~/Projects/tick-stock-panel
cd ~/Projects/tick-stock-panel

cp .env.example .env
# 必填: AUTH_PASSWORD（首次启动预置密码，只用字母数字，含 $ 会被 compose 展开）
# 可选: AI_PROVIDER / AI_BASE_URL / AI_API_KEY / AI_MODEL
# TICKFLOW_API_KEY 留空 = Free 试用模式（无实时/分钟/财务/除权因子）

docker compose build app        # 派生镜像（首次会拉基础镜像 ~1GB）
docker compose up -d app
curl -s localhost:3018/healthz  # {"status":"ok"}
```

`data/` 不入库，两种恢复方式：

```bash
# A) 从旧机整体拷（含历史 K 线 / 偏好 / 自选池 / 回测结果）
rsync -a --exclude 'logs/' old-machine:~/Projects/tick-stock-panel/data/ ./data/

# B) 只有本地 CSV 时重新灌库
docker exec -w /app TickFlow_Stock_Panel /app/.venv/bin/python /scripts_local/import_local_kline.py
```

## 3. 能力路由（数据源现状）

| 能力 | 提供方 | 实现 |
|---|---|---|
| 日K | `local_kline`（自建插件） | 直读 `/hostkline/adj_*.csv`，零网络 |
| 实时行情（**全市场**） | `mytdx`（自建插件） | 本地 enriched 代码表 + 0x054C，80 只/批，5,114 只约 2s |
| 分钟K（单只） | `mytdx` | 0x052D 逐标的，单只最多 9600 根 |
| 全量分钟（修复轮） | `mytdx` | `get_intraday_batch`，N 个独立会话（默认 3）并发 0x052D，每只全当天 ≈240 根，5,114 只约 52–58s |
| 全量分钟（增量轮） | `mytdx` | `get_intraday_latest(count=3)`，每只只取最新 3 根；**请求数不变**（TDX 无批量分钟端点），传输量 ≈479KB/轮（修复轮 ≈39MB），实测 40.7s |
| 五档盘口 | `mytdx` | 0x0547，单批 ≤100 只 |
| 除权因子 | 无（故意不接） | 本地 CSV 已是前复权，再声明 adj_factor 会二次复权 |
| 财务数据 / 基本面 | 上游 TickFlow | None 档不可用，未接 |

- 日K 路由在 设置 → 数据源 → 日K = 本地K线 (通达信CSV)；插件源码 `plugins_local/local_kline/`，
  只读挂载到 `/app/app/plugins/local_kline`，启动时自动发现注册。
- 面板日 K / enriched 主体由 `scripts_local/import_local_kline.py` 直写存储层（730 万行约 4s + enriched 27s）；
  插件的价值是「按需补齐 / 管道同步」时不再联网。
- 盘后管道的「拉 A 股」已关闭：`PUT /api/settings/preferences/pipeline-pull-types {"pipeline_pull_a_share": false}`。
- 指数仍走 TickFlow 免费通道（`pipeline_pull_index=true`，每交易日 15:35 拉 599 只）。

## 4. mytdx 接入的关键点

1. **vendor 源码只读挂载**：`./vendor:/app/vendor:ro`，插件 `sys.path.insert(0, '/app/vendor')` 导入 `mytdx`
   （协议层纯标准库、零三方依赖，linux 容器直接可跑）。升级 mytdx 后同步源码：
   ```bash
   rsync -a --exclude '__pycache__' --exclude '*.pyc' ~/Projects/mytdx/src/mytdx/ vendor/mytdx/
   docker restart TickFlow_Stock_Panel
   ```
2. **Rust 连接池**：`docker-mytdx/mytdx_py-<ver>-cp310-abi3-manylinux_2_28_aarch64.whl` 构建时装进 `/app/.venv`；
   插件 `_call()` 内 `enable_native_pool(int(os.environ.get("MYTDX_POOL_SIZE","2")), timeout=6.0)`。
   池 2 槽 + keep-alive + 多主站故障迁移；`MYTDX_POOL_SIZE` 是逃生门（1 = 纯串行）。
   实测：串行 p50 20–25ms，与槽数无关；8 槽只在 8 线程并发时有优势，生产用不到。
3. **间隔上限补丁**：上游把盘中分钟落盘间隔钳在 120s（为 TickFlow universe 端点设计，每标的只回最新 3 根）。
   mytdx 是「每轮全量重扫当天」，放慢只影响新鲜度、不丢分钟，故 `docker-mytdx/Dockerfile` 构建时把
   `REFRESH_INTERVAL_MAX` / `_MINUTE_REFRESH_INTERVAL_MAX` 放宽到 600，并带 `grep` 守卫 ——
   上游改了常量名会**构建立即失败**，不会静默失效。
4. **宿主机桥已下线**：`scripts_local/mytdx_bridge.py` + `~/Library/LaunchAgents/com.army.tsp-mytdx-bridge.plist`
   仅作 vendor 缺失时的回退留存（当前 unload，:17801 不监听）。

## 5. 常用运维

```bash
# 升级 TSP（备份 → retag prev → build --pull → up → 自检 → 失败回滚）
scripts_local/update_tsp.sh
scripts_local/update_tsp.sh --verify-only     # 只自检
scripts_local/update_tsp.sh --force           # 跳过交易时段保护（9:30–11:30 / 13:00–15:00）

# 连接池自检（容器内）
docker cp scripts_local/mytdx_pool_check.py TickFlow_Stock_Panel:/tmp/ && \
  docker exec TickFlow_Stock_Panel /app/.venv/bin/python /tmp/mytdx_pool_check.py

# 盘中分钟落盘节奏（当前 300s；允许 3–600）
#   300s = 18.5 req/s，新鲜度 ≤5 分钟，与板块轮动的 5 分钟桶对齐
#   90s  = 62 req/s（原值）
#   关闭则行业/概念分时与板块轮动无数据（个股分时仍按需现拉）
curl -b cookies -X PUT localhost:3018/api/settings/preferences/realtime-monitor \
  -H 'Content-Type: application/json' \
  -d '{"minute_refresh_enabled": true, "minute_refresh_interval": 300}'

# 分钟基准标记（缺少时行业分时会告警「基准未签约」）
curl -b cookies -X POST localhost:3018/api/kline/minute-migrate

# 收盘补分钟尾巴（补齐 14:56–15:00；盘中落盘按间隔跑，最后一轮常在 14:55）
#   已完整时 0.1s 短路；工作日 15:05 由 Hermes cron 自动跑，launchd 模板见 scripts_local/launchd/
./scripts_local/backfill_minute_host.sh
./scripts_local/backfill_minute_host.sh --force     # 强制重跑（即使已到 15:00）

# 导入 / 增量同步
docker exec -w /app TickFlow_Stock_Panel /app/.venv/bin/python /scripts_local/import_local_kline.py --incremental
```

盘后本机 K 线增量同步（launchd 工作日 15:50，本地 K 线 cron 15:30 更新、15:40 质量守卫）：

```bash
sed "s|__PROJ__|$PWD|g" scripts_local/launchd/com.army.tsp-local-kline.plist.template \
  > ~/Library/LaunchAgents/com.army.tsp-local-kline.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.army.tsp-local-kline.plist
launchctl kickstart -k gui/$(id -u)/com.army.tsp-local-kline   # 立即跑一次
cat state/sync_local_kline.rc                                  # 0 = 成功
```

## 6. 上游更新怎么处理（核心流程）

本地只新增文件、不改上游文件，所以 **merge 预期零冲突**：

```bash
cd ~/Projects/tick-stock-panel
git remote -v                      # origin=ywarmy/...  upstream=shy3130/...
git fetch upstream
git merge upstream/main            # 预期 Fast-forward 或 clean merge
docker compose build --pull app    # --pull 必带，否则还是旧基础镜像
docker compose up -d app
scripts_local/update_tsp.sh --verify-only
```

要点：

- **`build --pull` 必带**：派生镜像 `FROM ghcr.io/shy3130/tick-stock-panel:latest`，不 pull 拿不到新底层。
- **唯一可能冲突的文件是 `.gitignore`**（本地末尾追加了 `state/`、`*.bak-*`）。冲突时保留上游版本，再追加回本地那几行。
- **上游改了间隔常量** → build 因守卫失败报错 → 按新写法调整 `docker-mytdx/Dockerfile` 的 sed 再 build。
- **上游新增 compose 服务/挂载** → 检查 `docker-compose.override.yml` 是否仍完整（override 只覆盖
  `image` / `build` / `volumes`，新增挂载需手工补）。
- 升级前手工留个回滚点也可以：`docker tag tickflow-stock-panel:mytdx-<ver> tickflow-stock-panel:prev-$(date +%Y%m%d_%H%M%S)`
  （`update_tsp.sh` 已自动做）。

## 7. 回滚

```bash
docker images | grep tickflow-stock-panel          # 找 prev-<ts>
docker tag tickflow-stock-panel:prev-<ts> tickflow-stock-panel:mytdx-0.5.16
docker compose up -d app
```

## 8. 故障排查

| 现象 | 排查 |
|---|---|
| 面板 `version` 与预期不符 | `docker compose config \| grep image`（派生 tag 不存在会静默用 base） |
| 全市场宽度停在旧值 | `docker logs … \| grep "mytdx 全市场快照"`；查插件 `get_realtime()` 是否返回空 |
| 行业/概念分时「分钟数据未落盘」 | `curl /api/settings/minute-refresh/status`；看 `minute_refresh_enabled` / `gate_reason` |
| 分钟数据 `basis: mixed` | `docker exec … test -f /app/data/kline_minute/.raw_basis`；缺失则 `POST /api/kline/minute-migrate` |
| 连接池没起来 | `docker logs … \| grep -i native`；容器内 `python -c "import mytdx_native"`；`MYTDX_POOL_SIZE` |
| 7709 连不上 | `lsof -nP -iTCP:7709 -sTCP:ESTABLISHED`（容器应持 2~3 条） |
| 登录 401「未登录或会话已过期」 | 容器重启后内存会话失效，重新 `POST /api/auth/login` |
| 面板数字不刷新但日志在动 | 关闭的浏览器不影响后台；是 SSE/轮询断了，刷新页面即可 |

## 9. 已知上游坑

1. **首装 enriched 为空时 `/api/kline/daily` 必 502**：`daily_bootstrap` 在 `slot("normal")` 内又请求 `slot("exclusive")`，
   抛 `RuntimeError: cannot upgrade a held heavy-job reservation`。本机已通过导入数据 + 重建 enriched 绕过（缓存非空即不触发）。
2. **onboarding 向导可能卡在 2/5**（前端动画/状态未推进）。兜底：`POST /api/settings/onboarding/complete`，
   再清 `localStorage['tf-query-cache']` 后刷新。
3. 报表/契约里 `pipeline_pull_*` 在 `GET /api/settings` 返回 `None` 属正常（配置在 preferences.json，读取键不同）。
4. 前端 `.env` 里 `$` 会被 Compose 展开；密码只用字母数字。
5. **`docker compose pull` 不可用**：派生 tag 本地构建、GHCR 上不存在，必须 `docker pull` 基础镜像 + `compose build`。
