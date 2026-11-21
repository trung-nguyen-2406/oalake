#!/usr/bin/env bash
# Bước 5: Trino (truy vấn tương tác trên Iceberg) và Superset (dashboard).
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
gcloud container clusters get-credentials "$CLUSTER" --zone "$ZONE" >/dev/null

helm repo add trino https://trinodb.github.io/charts/ >/dev/null 2>&1 || true
helm repo update >/dev/null
mkdir -p .rendered
envsubst '${BUCKET} ${PROJECT_ID}' < k8s/trino-values.yaml > .rendered/trino-values.yaml
helm upgrade --install trino trino/trino --version 1.40.0 -n "$NS" -f .rendered/trino-values.yaml --wait --timeout 15m

kubectl -n "$NS" get secret superset-secret >/dev/null 2>&1 || \
  kubectl -n "$NS" create secret generic superset-secret \
    --from-literal=SECRET_KEY="$(openssl rand -base64 42)" \
    --from-literal=ADMIN_PASSWORD="${SUPERSET_ADMIN_PASSWORD:-LakeAdmin-2026}"
envsubst '${SUPERSET_IMAGE}' < k8s/30-superset.yaml | kubectl apply -f -
kubectl -n "$NS" rollout status deploy/superset --timeout=600s
kubectl -n "$NS" get pods -o wide
echo "OK 05_serving"
