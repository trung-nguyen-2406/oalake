#!/usr/bin/env bash
# Bật cụm đầu buổi làm việc (node pool 0 -> đủ node). Mất 3-5 phút.
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
gcloud container clusters resize "$CLUSTER" --zone "$ZONE" --node-pool default-pool --num-nodes 1 -q
gcloud container clusters resize "$CLUSTER" --zone "$ZONE" --node-pool work --num-nodes "$WORK_NODES" -q
gcloud container clusters get-credentials "$CLUSTER" --zone "$ZONE"
kubectl wait --for=condition=Ready nodes --all --timeout=600s
kubectl -n "$NS" get pods -o wide
