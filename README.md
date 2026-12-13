# oalake — Scientific Knowledge Lake (IT4931 · Lớp 175681 · Đề tài số 4)

Hệ thống Lakehouse phân tích dữ liệu khoa học **OpenAlex** (tập mẫu 30,12 GB Works + 0,57 GB danh mục) theo kiến trúc:
`OpenAlex Snapshot → Downloader → GCS → Apache Iceberg (Bronze → Silver → Gold) → Apache Spark 3.5.7 → Trino 476 → Apache Superset 5.0.0`, triển khai trên cụm **GKE** (1 node `svc` + 2 node `work`).

## Thành viên thực hiện

| Họ và tên | MSSV | Vai trò chính |
|---|---|---|
| Nguyễn Thị Hải Linh | `202416263` | Cấu hình Free Trial (`DISK_GB`), Dashboard Superset (3 tab, 14 biểu đồ), DAG `W1`, thí nghiệm chịu lỗi E6 |
| Nguyễn Phong | `202400066` | Thí nghiệm chiến lược Join (E1) & Data Skew (E4), phân tích Execution Plan, báo cáo kỹ thuật & slide bảo vệ |
| Nguyễn Quý Trung | `202416756` | Dựng hạ tầng GKE/GCS/Iceberg (`infra/`, `tools/`, `e2e_check`), harness `bench.py`, thí nghiệm E2, E3, E5 |

## Cấu trúc kho mã nguồn

| Thư mục / Tệp | Nội dung |
|---|---|
| `env.sh` | Cấu hình chung của cụm và bucket (chỉ sửa `PROJECT_ID` khi dựng mới) |
| `infra/` | 5 script dựng hạ tầng GCP & Kubernetes, chạy theo thứ tự `01` → `05` |
| `docker/` | Dockerfile tùy chỉnh cho Spark (Iceberg + GCS connector) và Superset (driver Trino) |
| `k8s/` | Manifest PostgreSQL 16 (JDBC catalog), Spark History Server, Superset; Helm values của Trino |
| `spark/jobs/` | Downloader (`download_openalex.py`), ETL Bronze/Silver, Gold, `skew_profile.py`, `build_layouts.py`, `bench.py` |
| `tools/` | Script vận hành: bật/tắt cụm (`up.sh`, `down.sh`), nộp job (`submit.sh`), tải dữ liệu, chaos, mở UI, Trino CLI |
| `sql/` | Kiểm chứng chéo (`checks.sql`), truy vấn mẫu (`demo_queries.sql`), virtual dataset Superset (`superset_datasets.sql`), bảng báo cáo (`report_tables.sql`) |
| `tests/` | Unit test logic chọn subset (chạy offline) |
| `experiments/` | Kết quả CSV, Execution Plan và log Spark đã xuất từ cụm thực tế |
| `docs/` | Sơ đồ `erd.mmd`, `architecture.mmd` và ảnh chụp DAG/Timeline/Dashboard |
| `dashboards/` | Gói export Dashboard Apache Superset (`dashboard_export_20261130T082215.zip`) |

## Yêu cầu tiên quyết

* Tài khoản **Google Cloud Platform** (hoạt động trên gói Free Trial 300 USD) đã bật billing.
* Thực thi toàn bộ lệnh trong **Google Cloud Shell** từ thư mục gốc của repo (đã có sẵn `gcloud`, `kubectl`, `helm`, `python3`).
* Sửa `PROJECT_ID` trong `env.sh` (hoặc export biến môi trường `PROJECT_ID` trước khi chạy).

## Hướng dẫn tái dựng hệ thống từ đầu

### Bước 1 — Dựng hạ tầng GKE, GCS và các dịch vụ nền
```bash
# 0. Kiểm tra / sửa PROJECT_ID trong env.sh
bash infra/01_project.sh      # Bật API, tạo GCS bucket, Artifact Registry, service account + key, kiểm tra quota
bash infra/02_cluster.sh      # Tạo GKE: 1 node pool svc (e2-standard-4) + 2 node pool work (e2-highmem-4)
bash infra/03_images.sh       # Build image Spark và Superset bằng Cloud Build
bash infra/04_platform.sh     # Triển khai namespace, secret, PostgreSQL 16, Spark Operator, History Server
tools/submit.sh smoke smoke.py --executors 2          # Phải thấy "SMOKE OK"
bash infra/05_serving.sh      # Triển khai Trino và Apache Superset
```
*(Tùy chọn kiểm thử trên môi trường mới: chạy `python3 tests/test_selection.py` offline, hoặc `tools/e2e_check.sh` để chạy thử toàn luồng với ~1 GB dữ liệu trước khi tải 30 GB; không chạy `e2e_check.sh` lên cụm đang lưu dữ liệu thật.)*

### Bước 2 — Tải dữ liệu mẫu OpenAlex (30,12 GB Works + 100% danh mục)
```bash
python3 spark/jobs/download_openalex.py --dry-run --tiers-gb 10,20,30   # Xem trước tập mẫu sẽ chọn
tools/download.sh --tiers-gb 10,20,30                                   # Tải Works (3 tier: 10/20/30 GB) + danh mục
tools/download.sh --verify                                              # Đối chiếu GCS với selection.json
```

### Bước 3 — Chạy pipeline ETL 3 tầng (Bronze → Silver → Gold) và đối chứng Trino
```bash
tools/submit.sh bronze etl_bronze.py                  # Raw JSONL.gz -> lake.bronze.works
tools/submit.sh silver etl_silver.py                  # -> 10 bảng lake.silver.* + lake.meta.dq_report
tools/submit.sh gold build_gold.py                    # -> 15 bảng lake.gold.* + lưu physical plan
tools/trino.sh -f sql/checks.sql                      # Đối chứng chéo Spark–Trino, cột ok phải là true
```

### Bước 4 — Hồ sơ lệch khóa, Layouts và 6 thí nghiệm E1–E6
```bash
tools/submit.sh skew skew_profile.py                  # Thống kê skew 8 khóa join -> lake.meta.skew_summary
tools/submit.sh layouts build_layouts.py              # Tạo 6 bảng partition/bucket trong lake.layouts
tools/quiet.sh on                                     # Tắt Trino worker + Superset để cô lập tài nguyên đo
tools/submit.sh e1 bench.py -- --exp e1 --reps 3
tools/submit.sh e2 bench.py -- --exp e2 --reps 3
for n in 4 2 1; do tools/submit.sh e3-x$n bench.py --executors $n -- --exp e3 --reps 3; done
tools/submit.sh e4 bench.py -- --exp e4 --reps 3
tools/submit.sh e5 bench.py -- --exp e5 --reps 3
tools/submit.sh e6-clean bench.py -- --exp e6 --variant clean --reps 2
# E6 bơm lỗi (mở 2 tab Cloud Shell):
#   Tab 1: tools/submit.sh e6-early bench.py -- --exp e6 --variant fault_early --reps 1
#   Tab 2 (khi Tab 1 in "executors=4"): tools/chaos.sh e6-early <0.3 x thời gian clean (giây)>
# Lặp lại tương tự với e6-late / fault_late / <0.7 x thời gian clean (giây)>
tools/quiet.sh off
tools/export_results.sh                               # Xuất CSV + execution plan -> experiments/
tools/trino.sh -f sql/report_tables.sql > experiments/results/report_tables.txt
```

### Bước 5 — Truy cập UI và khôi phục Dashboard Superset
```bash
tools/ui.sh superset    # http://localhost:8088
tools/ui.sh history     # Spark History Server (18080)
tools/ui.sh trino       # Trino UI (8080)
```
Trong Superset, import trực tiếp gói dashboard tại `dashboards/dashboard_export_20261130T082215.zip` (hoặc tạo lại các virtual dataset từ `sql/superset_datasets.sql` kết nối qua Trino tới catalog `lake`).

## Vận hành hằng ngày (tiết kiệm credit)
```bash
tools/up.sh        # Khởi động lại cụm đầu buổi (3–5 phút)
tools/down.sh      # Thu hồi node về 0 cuối buổi để không tiêu tốn credit
```

## Phiên bản đã cố định
Spark `3.5.7` · Apache Iceberg `1.10.0` · GCS connector `hadoop3-2.2.21` · PostgreSQL `16` · Spark Operator chart `2.4.0` · Trino `476` (chart `1.40.0`) · Apache Superset `5.0.0`
