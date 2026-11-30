#!/bin/bash
# TSP 升级一键脚本（2026-11-30 起：派生镜像 tickflow-stock-panel:mytdx-<ver>）
#
# 用法：
#   ./scripts_local/update_tsp.sh              # 升级上游 GHCR + 重建派生镜像 + 重启 + 自检
#   ./scripts_local/update_tsp.sh --verify-only # 只自检，不动容器
#   ./scripts_local/update_tsp.sh --force       # 跳过盘中保护（交易时段重启面板会丢 8~15s）
#   ./scripts_local/update_tsp.sh --mytdx-wheel ~/Downloads/mytdx_py-0.5.17-...whl
#                                               # 换 mytdx 版本：拷贝 wheel 进 docker-mytdx/ 并改写 Dockerfile
#
# 设计要点：
# - 上游镜像是 `FROM ...:latest`，`docker compose build` 会用缓存里的旧 base；
#   必须 `docker compose build --pull` 才会真的拉到新上游。
# - 重建前把当前镜像 retag 成 `tickflow-stock-panel:prev-<ts>`，失败可一条命令回滚。
# - `data/` 是 bind mount，升级不动它；但上游若改 enriched schema，需再跑一次
#   `import_local_kline.py`（本脚本只提示，不自动灌库）。
set -euo pipefail
export PATH=/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin

cd "$(dirname "$0")/.."
ROOT="$(pwd)"
TS="$(date +%Y%m%d_%H%M%S)"
LOG="logs/update_tsp_${TS}.log"
mkdir -p logs backups
exec > >(tee -a "$LOG") 2>&1

COMPOSE_FILE="$ROOT/docker-compose.override.yml"
DOCKERFILE="$ROOT/docker-mytdx/Dockerfile"
CONTAINER=TickFlow_Stock_Panel
UPSTREAM=ghcr.io/shy3130/tick-stock-panel:latest

say() { printf '\n== %s ==\n' "$*"; }
die() { printf '❌ %s\n' "$*"; exit 1; }

VERIFY_ONLY=0
FORCE=0
NEW_WHEEL=""
while [ $# -gt 0 ]; do
  case "$1" in
    --verify-only) VERIFY_ONLY=1 ;;
    --force) FORCE=1 ;;
    --mytdx-wheel) NEW_WHEEL="${2:?缺 wheel 路径}"; shift ;;
    *) die "未知参数 $1" ;;
  esac
  shift
done

# ---------- 0. 盘中保护 ----------
if [ "$VERIFY_ONLY" -eq 0 ]; then
  hm=$(date +%H%M)
  if [ "$FORCE" -eq 0 ] && { { [ "$hm" -ge 0915 ] && [ "$hm" -le 1130 ]; } || { [ "$hm" -ge 1300 ] && [ "$hm" -le 1505 ]; }; }; then
    die "现在是交易时段($hm)，重启面板会有 8~15s 不可用；午休(11:35-12:55)或收盘后跑，或加 --force"
  fi
fi

# ---------- 1. 自检（升级前后都能跑） ----------
verify() {
  say "6. 就绪与自检"
  local code=""
  for _ in $(seq 1 45); do
    code=$(curl -s -o /dev/null -m 3 -w '%{http_code}' http://127.0.0.1:3018/ || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || die "面板 45s 内未就绪（HTTP=$code），日志见 $LOG"
  echo "  / → 200"

  # 插件注册 + 能力路由（重建后约需 20~30s）
  sleep 20
  echo "  --- 插件加载 ---"
  docker logs --since 3m "$CONTAINER" 2>&1 | grep -E "能力路由|已注册|mytdx" | tail -5 | sed 's/^/    /' || true

  echo "  --- mytdx 池自检 ---"
  docker cp "$ROOT/scripts_local/mytdx_pool_check.py" "$CONTAINER":/tmp/ >/dev/null
  docker exec "$CONTAINER" uv run python /tmp/mytdx_pool_check.py 2>&1 | grep -v "package.json" | sed 's/^/    /'

  echo "  --- 近 2 分钟异常 ---"
  local errs
  errs=$(docker logs --since 2m "$CONTAINER" 2>&1 | grep -icE "traceback|critical" || true)
  echo "    traceback/critical: $errs"
}

if [ "$VERIFY_ONLY" -eq 1 ]; then
  verify
  say "自检完成（未重启容器）"
  exit 0
fi

# ---------- 2. 备份 ----------
say "1. 备份配置"
cp "$COMPOSE_FILE" "backups/docker-compose.override.yml.$TS"
cp -a plugins_local "backups/plugins_local.$TS"
[ -f .env ] && cp .env "backups/env.$TS"
echo "  backups/*.$TS ✓"

# ---------- 3. 当前镜像留档（回滚用） ----------
say "2. 记录当前镜像"
PREV_TAG=""
if docker inspect "$CONTAINER" >/dev/null 2>&1; then
  PREV_IMAGE=$(docker inspect "$CONTAINER" --format '{{.Config.Image}}')
  PREV_TAG="tickflow-stock-panel:prev-$TS"
  docker tag "$PREV_IMAGE" "$PREV_TAG"
  echo "  $PREV_IMAGE → $PREV_TAG"
else
  echo "  容器不存在，跳过"
fi

# ---------- 4. 可选：换 mytdx wheel ----------
if [ -n "$NEW_WHEEL" ]; then
  say "3. 换 mytdx wheel"
  [ -f "$NEW_WHEEL" ] || die "找不到 $NEW_WHEEL"
  base=$(basename "$NEW_WHEEL")
  rm -f docker-mytdx/mytdx_py-*.whl
  cp "$NEW_WHEEL" "docker-mytdx/$base"
  python3 - "$DOCKERFILE" "$base" <<'PY'
import re, sys
path, whl = sys.argv[1], sys.argv[2]
src = open(path).read()
src = re.sub(r"mytdx_py-[^\s\\]+\.whl", whl, src)
open(path, "w").write(src)
print("  Dockerfile →", whl)
PY
  # image tag 跟随版本（yaml 里 image: tickflow-stock-panel:mytdx-<ver>）
  ver=$(echo "$base" | sed -E 's/mytdx_py-([0-9.]+)-.*/\1/')
  python3 - "$COMPOSE_FILE" "$ver" <<'PY'
import re, sys
path, ver = sys.argv[1], sys.argv[2]
src = open(path).read()
src = re.sub(r"(image:\s*tickflow-stock-panel:)[\w.\-]+", r"\1mytdx-" + ver, src)
open(path, "w").write(src)
print("  compose image → tickflow-stock-panel:mytdx-" + ver)
PY
fi

# ---------- 5. 拉上游 + 重建 + 重启 ----------
say "4. 拉上游镜像"
docker pull "$UPSTREAM" | tail -2

say "5. 重建派生镜像（--pull 强制刷新 base）"
docker compose build --pull app | tail -4

rollback() {
  say "回滚"
  if [ -n "$PREV_TAG" ]; then
    cur=$(docker inspect "$CONTAINER" --format '{{.Config.Image}}' 2>/dev/null || echo "")
    python3 - "$COMPOSE_FILE" "$PREV_TAG" <<'PY'
import re, sys
path, tag = sys.argv[1], sys.argv[2]
src = open(path).read()
src = re.sub(r"(image:\s*)[\w.\-/:]+", r"\1" + tag, src, count=1)
open(path, "w").write(src)
print("  compose image →", tag)
PY
    docker compose up -d app | tail -2
    echo "  已回滚到旧镜像；备份在 backups/*.$TS"
  else
    echo "  无可回滚镜像，手动处理"
  fi
}
trap 'rollback' ERR

say "6. 重建容器"
docker compose up -d app | tail -3

verify
trap - ERR

say "完成"
echo "  镜像: $(docker inspect "$CONTAINER" --format '{{.Config.Image}}')"
echo "  回滚: docker tag $PREV_TAG <原tag> && docker compose up -d app   （或 cp backups/docker-compose.override.yml.$TS docker-compose.override.yml）"
echo "  日志: $LOG"
