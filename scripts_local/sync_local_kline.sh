#!/bin/bash
# 把本机 K线 增量同步进 TSP 容器 (launchd: com.army.tsp-local-kline, 工作日 15:50)
# - 读 ~/.hermes/data/kline/adj_*.csv 中 enriched 最新日期之后的新行
# - 只算新日期 enriched, 然后重启容器丢掉内存缓存
set -uo pipefail
export PATH="/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin"

PROJ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOG_DIR="$PROJ/logs"
STATE_DIR="$PROJ/state"
CT="TickFlow_Stock_Panel"
mkdir -p "$LOG_DIR" "$STATE_DIR"

STAMP="$(date +%Y%m%d)"
LOG="$LOG_DIR/sync_local_kline_${STAMP}.log"

# 运行锁: launchd 与手动重跑不重叠
LOCK="$STATE_DIR/sync_local_kline.lock"
if ! mkdir "$LOCK" 2>/dev/null; then
  echo "$(date '+%F %T') [skip] lock held" >> "$LOG"
  exit 0
fi
trap 'rmdir "$LOCK"' EXIT INT TERM

{
  echo "=== $(date '+%F %T') start ==="
  if ! docker ps --format '{{.Names}}' | grep -qx "$CT"; then
    echo "[error] container $CT not running"
    echo 2 > "$STATE_DIR/sync_local_kline.rc"
    exit 2
  fi

  IMPORT_OUT="$(docker exec -w /app "$CT" /app/.venv/bin/python /scripts_local/import_local_kline.py --incremental 2>&1)"
  rc=$?
  printf '%s\n' "${IMPORT_OUT}"
  echo "[import rc=${rc}]"
  # 2026-12-02: 增量行数日志改为 `incremental: rows >= <date> (replay Nd from <date>) -> N`，
  # 这里放宽成正则只认尾部数字，避免日志文案变化后永远解析成 0 → 永不重启 → 面板读旧缓存。
  new_rows="$(printf '%s\n' "${IMPORT_OUT}" | sed -n 's/.*incremental: .*-> *\([0-9][0-9]*\).*/\1/p' | tail -1)"

  if [ "${rc}" -eq 0 ] && [ "${new_rows:-0}" = "0" ]; then
    echo "[new_rows=0, skip restart]"
  elif [ "${rc}" -eq 0 ]; then
    echo "[new_rows=${new_rows:-?}, restart to drop caches]"
    docker restart "$CT" > /dev/null 2>&1
    for i in $(seq 1 30); do
      code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 http://127.0.0.1:3018/ || true)
      [ "${code}" = "200" ] && break
      sleep 2
    done
    echo "[container up, http=${code}]"
    [ "${code}" = "200" ] || rc=3
  fi

  echo "$rc" > "$STATE_DIR/sync_local_kline.rc"
  echo "=== $(date '+%F %T') end rc=$rc ==="
} >> "$LOG" 2>&1

# 日志保留 30 天
find "$LOG_DIR" -name 'sync_local_kline_*.log' -mtime +30 -delete 2>/dev/null
exit "${rc:-0}"
