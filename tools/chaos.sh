#!/usr/bin/env bash
# Thí nghiệm E6: xoá cưỡng bức 1 executor pod khi job đang join.
#   tools/chaos.sh <tên-app> <số giây chờ sau mốc E6_FAULT_WINDOW_START>
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
APP="$1"; DELAY="${2:-60}"
mkdir -p logs; LOG="logs/chaos-${APP}-$(date +%Y%m%d-%H%M%S).log"
SEL="sparkoperator.k8s.io/app-name=${APP},spark-role=executor"
stamp() { date -u +%Y-%m-%dT%H:%M:%SZ; }

echo "$(stamp) chờ mốc E6_FAULT_WINDOW_START trong log driver..." | tee -a "$LOG"
until kubectl -n "$NS" logs "${APP}-driver" 2>/dev/null | grep -q "E6_FAULT_WINDOW_START"; do sleep 2; done
echo "$(stamp) thấy mốc, chờ ${DELAY}s" | tee -a "$LOG"
sleep "$DELAY"

kubectl -n "$NS" get pods -l "$SEL" -o wide | tee -a "$LOG"
VICTIM=$(kubectl -n "$NS" get pods -l "$SEL" --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')
echo "$(stamp) KILL ${VICTIM}" | tee -a "$LOG"
kubectl -n "$NS" delete pod "$VICTIM" --grace-period=0 --force 2>&1 | tee -a "$LOG"

echo "$(stamp) theo dõi executor thay thế trong 180s" | tee -a "$LOG"
timeout 180 kubectl -n "$NS" get pods -l "$SEL" -w 2>/dev/null | while read -r line; do
  echo "$(stamp) $line"
done | tee -a "$LOG" || true
echo "log: $LOG"
