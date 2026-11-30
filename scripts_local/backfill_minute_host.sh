#!/bin/bash
# 宿主机入口：收盘后补跑一轮 TSP 全量分钟落盘（补齐 14:56–15:00 尾巴）
#
# 与 ~/.hermes/scripts/tsp_minute_backfill.sh 等价，差别是项目路径由脚本自身位置推导，
# 便于在新机上随仓库部署（launchd 模板见同目录 launchd/com.army.tsp-minute-backfill.plist.template）。
#
# 用法：./scripts_local/backfill_minute_host.sh [--force]
# 调度：工作日 15:05（Hermes cron 或 launchd 任选其一，两路并存也安全：分区到 15:00 后自动短路）
set -uo pipefail
export LANG=en_US.UTF-8 LC_ALL=en_US.UTF-8
export PATH="/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"

PROJ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="$PROJ/logs"
mkdir -p "$LOG_DIR"
LOG="$LOG_DIR/minute_backfill.log"
CT="TickFlow_Stock_Panel"

if ! docker ps --filter "name=$CT" --filter "status=running" --format '{{.Names}}' | grep -q "$CT"; then
    echo "$(date '+%F %T') [FAIL] container $CT not running" >> "$LOG"
    echo "[FAIL] container not running"
    exit 1
fi

OUT=$(docker exec -w /app "$CT" /app/.venv/bin/python /scripts_local/minute_backfill.py "$@" 2>>"$LOG")
RC=$?
echo "$(date '+%F %T') rc=$RC out=$OUT" >> "$LOG"
[ "$RC" -ne 0 ] && { echo "[FAIL] backfill rc=$RC"; exit 1; }
echo "$OUT"
exit 0
