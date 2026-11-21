#!/usr/bin/env bash
# Đẩy code trong spark/jobs lên cụm dưới dạng ConfigMap (mount vào /opt/lake/jobs của driver/executor).
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
kubectl -n "$NS" delete configmap spark-jobs --ignore-not-found >/dev/null
kubectl -n "$NS" create configmap spark-jobs --from-file=spark/jobs/ >/dev/null
echo "synced spark/jobs -> configmap/spark-jobs"
