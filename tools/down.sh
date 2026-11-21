#!/usr/bin/env bash
# Tắt cụm cuối buổi: đưa cả 2 node pool về 0 node. Dữ liệu ở GCS và đĩa Postgres vẫn còn.
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
if kubectl -n "$NS" get sparkapplication 2>/dev/null | grep -E "RUNNING|SUBMITTED" ; then
  echo "!! Còn Spark job đang chạy. Chờ xong hoặc xoá rồi chạy lại down.sh" >&2; exit 1
fi
gcloud container clusters resize "$CLUSTER" --zone "$ZONE" --node-pool work --num-nodes 0 -q
gcloud container clusters resize "$CLUSTER" --zone "$ZONE" --node-pool default-pool --num-nodes 0 -q
echo "Cụm đã về 0 node."
