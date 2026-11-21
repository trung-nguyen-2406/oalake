#!/usr/bin/env bash
# Trước khi đo benchmark: tắt Trino worker + Superset để không tranh CPU/RAM với executor.
#   tools/quiet.sh on   -> tắt (chế độ đo)      tools/quiet.sh off  -> bật lại
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
case "${1:-}" in
  on)  kubectl -n "$NS" scale deploy/trino-worker --replicas=0; kubectl -n "$NS" scale deploy/superset --replicas=0;;
  off) kubectl -n "$NS" scale deploy/trino-worker --replicas=2; kubectl -n "$NS" scale deploy/superset --replicas=1
       # chờ Trino worker sẵn sàng: export_results.sh và dashboard cần worker mới chạy được truy vấn
       kubectl -n "$NS" rollout status deploy/trino-worker --timeout=300s;;
  *) echo "dùng: tools/quiet.sh on|off" >&2; exit 2;;
esac
kubectl -n "$NS" get deploy
