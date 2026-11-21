#!/usr/bin/env bash
# Bước 3: build 2 image bằng Cloud Build (không cần Docker ở máy) và đẩy lên Artifact Registry.
# Chạy lại khi sửa Dockerfile. Sửa code trong spark/jobs KHÔNG cần build lại.
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
gcloud builds submit docker/spark    --tag "$SPARK_IMAGE"    --timeout=20m
gcloud builds submit docker/superset --tag "$SUPERSET_IMAGE" --timeout=20m
gcloud artifacts docker images list "${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}" --format="table(package,tags)" --include-tags
echo "OK 03_images"
