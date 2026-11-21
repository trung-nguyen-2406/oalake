#!/usr/bin/env bash
# Bước 2 (chạy 1 lần): tạo cụm GKE 1 zone gồm pool svc (default-pool) và pool work.
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh

# default-pool = pool "svc": Postgres, Trino coordinator, Superset, History Server, Spark driver.
gcloud container clusters describe "$CLUSTER" --zone "$ZONE" >/dev/null 2>&1 || \
gcloud container clusters create "$CLUSTER" --zone "$ZONE" --release-channel regular \
  --num-nodes 1 --machine-type "$SVC_MACHINE" \
  --disk-type pd-balanced --disk-size "$DISK_GB" \
  --node-labels pool=svc

# pool "work": Spark executor (2 executor/node) và Trino worker.
gcloud container node-pools describe work --cluster "$CLUSTER" --zone "$ZONE" >/dev/null 2>&1 || \
gcloud container node-pools create work --cluster "$CLUSTER" --zone "$ZONE" \
  --num-nodes "$WORK_NODES" --machine-type "$WORK_MACHINE" \
  --disk-type pd-balanced --disk-size "$DISK_GB" \
  --node-labels pool=work

gcloud container clusters get-credentials "$CLUSTER" --zone "$ZONE"
kubectl get nodes -L pool
echo "OK 02_cluster"
