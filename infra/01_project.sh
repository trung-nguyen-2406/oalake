#!/usr/bin/env bash
# Bước 1 (chạy 1 lần): bật API, tạo bucket, kho image, service account và key.
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh

gcloud config set project "$PROJECT_ID"

# API cần dùng: GKE, Artifact Registry (kho image), Cloud Build (build image không cần Docker ở máy), GCS.
gcloud services enable container.googleapis.com artifactregistry.googleapis.com \
  cloudbuild.googleapis.com storage.googleapis.com compute.googleapis.com

# Bucket chứa raw + warehouse Iceberg + event log + kết quả thí nghiệm.
gcloud storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 || \
  gcloud storage buckets create "gs://$BUCKET" --location="$REGION" --uniform-bucket-level-access
# Spark History Server cần "thư mục" tồn tại trước.
echo "keep" | gcloud storage cp - "gs://$BUCKET/spark-events/.keep"

# Kho chứa 2 image tự build.
gcloud artifacts repositories describe "$AR_REPO" --location="$REGION" >/dev/null 2>&1 || \
  gcloud artifacts repositories create "$AR_REPO" --repository-format=docker --location="$REGION"

# Service account mà Spark/Trino/downloader dùng để đọc ghi bucket.
gcloud iam service-accounts describe "$GSA_EMAIL" >/dev/null 2>&1 || \
  gcloud iam service-accounts create "$GSA" --display-name="lake storage access"
for role in roles/storage.objectAdmin roles/storage.legacyBucketReader; do
  gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
    --member="serviceAccount:$GSA_EMAIL" --role="$role" >/dev/null
done
# Key JSON: chỉ nằm ở Cloud Shell của người C và trong Secret của cụm. KHÔNG commit.
[ -f "$HOME/lake-key.json" ] || \
  gcloud iam service-accounts keys create "$HOME/lake-key.json" --iam-account="$GSA_EMAIL"

# Cloud Build và node GKE dùng Compute default SA; cấp sẵn quyền đẩy/kéo image và ghi log.
PNUM=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
for role in roles/artifactregistry.writer roles/logging.logWriter roles/storage.objectViewer; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" --condition=None -q \
    --member="serviceAccount:${PNUM}-compute@developer.gserviceaccount.com" --role="$role" >/dev/null
done

echo "== Quota (cần CPUS >= 12, CPUS_ALL_REGIONS >= 12, SSD_TOTAL_GB >= 310) =="
gcloud compute regions describe "$REGION" --flatten="quotas[]" \
  --format="table(quotas.metric,quotas.limit,quotas.usage)" | grep -E "^(CPUS|E2_CPUS|SSD_TOTAL_GB|IN_USE_ADDRESSES) " || true
gcloud compute project-info describe --flatten="quotas[]" \
  --format="table(quotas.metric,quotas.limit,quotas.usage)" | grep -E "^CPUS_ALL_REGIONS " || true
echo "OK 01_project"
