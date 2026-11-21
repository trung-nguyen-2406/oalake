#!/usr/bin/env bash
# Bước 4: namespace, secret, Postgres (Iceberg catalog), Spark Operator, History Server.
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
gcloud container clusters get-credentials "$CLUSTER" --zone "$ZONE" >/dev/null

kubectl apply -f k8s/00-base.yaml

# Key GCS cho mọi pod cần đọc/ghi bucket.
kubectl -n "$NS" get secret gcp-key >/dev/null 2>&1 || \
  kubectl -n "$NS" create secret generic gcp-key --from-file=key.json="$HOME/lake-key.json"

# PostgreSQL: lưu catalog Iceberg (bảng nào, metadata file nào) và metadata của Superset.
kubectl apply -f k8s/10-postgres.yaml
kubectl -n "$NS" rollout status statefulset/postgres --timeout=300s

# Spark Operator: biến YAML "SparkApplication" thành driver + executor pod.
helm repo add spark-operator https://kubeflow.github.io/spark-operator >/dev/null 2>&1 || true
helm repo update >/dev/null
helm upgrade --install spark-operator spark-operator/spark-operator --version 2.4.0 \
  -n spark-operator --create-namespace \
  --set "spark.jobNamespaces={$NS}" \
  --set controller.nodeSelector.pool=svc --set webhook.nodeSelector.pool=svc --wait --timeout 10m

# History Server: xem lại DAG / SQL plan / task của mọi job đã chạy (đọc event log trên GCS).
envsubst '${BUCKET} ${SPARK_IMAGE}' < k8s/20-history-server.yaml | kubectl apply -f -
kubectl -n "$NS" rollout status deploy/spark-history --timeout=300s

tools/sync_jobs.sh
kubectl -n "$NS" get pods -o wide
echo "OK 04_platform"
