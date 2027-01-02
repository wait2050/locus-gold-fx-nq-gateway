#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
PID_FILE="$DIR/gateway.pid"
LOG_FILE="$DIR/gateway.log"
PORT="${LOCUS_GW_PORT:-18899}"

if [[ -f "$PID_FILE" ]] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
  echo "Locus 黄金/NQ 网关已在运行 (PID $(cat "$PID_FILE")) -> http://127.0.0.1:$PORT"
  exit 0
fi

nohup python3 "$DIR/server.py" > "$LOG_FILE" 2>&1 &
PID=$!
echo "$PID" > "$PID_FILE"

for _ in $(seq 1 40); do
  if curl -fsS "http://127.0.0.1:$PORT/api/v3/ping" >/dev/null 2>&1; then
    echo "启动成功 (PID $PID) -> http://127.0.0.1:$PORT"
    exit 0
  fi
  if ! kill -0 "$PID" 2>/dev/null; then
    rm -f "$PID_FILE"
    echo "启动失败，进程已退出，日志如下 ($LOG_FILE)：" >&2
    tail -n 30 "$LOG_FILE" >&2
    exit 1
  fi
  sleep 0.25
done

echo "启动超时，请查看日志: $LOG_FILE" >&2
exit 1
