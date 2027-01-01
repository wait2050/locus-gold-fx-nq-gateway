#!/usr/bin/env bash
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
PID_FILE="$DIR/gateway.pid"

if [[ -f "$PID_FILE" ]]; then
  PID="$(cat "$PID_FILE")"
  if kill -0 "$PID" 2>/dev/null; then
    kill "$PID"
    for _ in $(seq 1 20); do
      kill -0 "$PID" 2>/dev/null || break
      sleep 0.1
    done
    echo "已停止 Locus 网关 (PID $PID)"
  else
    echo "进程已不在运行"
  fi
  rm -f "$PID_FILE"
else
  echo "未找到运行中的网关 PID 文件"
fi
