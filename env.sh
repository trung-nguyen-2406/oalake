# Cấu hình dùng chung. Mọi script trong tools/ đều `source env.sh`.
# CHỈ SỬA DÒNG PROJECT_ID (đúng ID project GCP của nhóm), các dòng khác giữ nguyên.
export PROJECT_ID="${PROJECT_ID:-oalake-1742}"

export REGION="us-central1"
export ZONE="us-central1-a"
export CLUSTER="lake"
export NS="lake"
export BUCKET="${PROJECT_ID}-lake"
export AR_REPO="lake"
export SPARK_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/spark:3.5.7-1"
export SUPERSET_IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/superset:5.0.0-1"
export GSA="lake-sa"                                   # service account đọc/ghi bucket
export GSA_EMAIL="${GSA}@${PROJECT_ID}.iam.gserviceaccount.com"

# Kích thước cụm (12 vCPU). Chỉ đổi khi mục 5 của kế hoạch bảo đổi.
export SVC_MACHINE="e2-standard-4"
export WORK_MACHINE="e2-highmem-4"
export WORK_NODES="2"
export DISK_GB="100"

# gcloud dùng đúng project kể cả khi Cloud Shell mở phiên mới chưa chọn project.
export CLOUDSDK_CORE_PROJECT="$PROJECT_ID"

if [ "$PROJECT_ID" = "oalake-1742" ]; then
  echo "!! Chưa đặt PROJECT_ID trong env.sh" >&2
fi
