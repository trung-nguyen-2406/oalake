# oalake — Scientific Knowledge Lake (BDSP Project 4)

OpenAlex snapshot → Downloader → GCS → Iceberg → Spark → Trino → Superset, chạy trên GKE.
Mọi lệnh chạy trong **Google Cloud Shell** từ thư mục gốc repo. Kế hoạch chi tiết và giải thích nằm trong tài liệu kế hoạch của nhóm.

## Cấu trúc
| Thư mục | Nội dung |
|---|---|
| `env.sh` | Cấu hình chung (chỉ sửa `PROJECT_ID`) |
| `infra/` | 5 script dựng hạ tầng, chạy theo thứ tự 01 → 05 |
| `docker/` | Dockerfile Spark (Iceberg + GCS connector) và Superset (driver Trino) |
| `k8s/` | Manifest Postgres, History Server, Superset; values của Trino |
| `spark/jobs/` | Downloader, ETL bronze/silver, gold, skew profile, layouts, benchmark |
| `tools/` | Bật/tắt cụm, submit job, tải dữ liệu, chaos, mở UI, Trino CLI, xuất kết quả |
| `sql/` | Truy vấn kiểm chứng (`checks.sql`), demo (`demo_queries.sql`), dataset Superset (`superset_datasets.sql`), bảng số liệu báo cáo (`report_tables.sql`) |
| `tests/` | Test logic chọn subset (chạy offline) |
| `experiments/` | Kết quả, plan, log được xuất ra để commit |
| `docs/` | `erd.mmd`, `architecture.mmd` (dán vào mermaid.live để xuất hình) |
| `dashboards/` | File ZIP export dashboard Superset |

## Dựng lại từ đầu
```bash
# 0. sửa PROJECT_ID trong env.sh
bash infra/01_project.sh      # API, bucket, Artifact Registry, service account + key, in quota
bash infra/02_cluster.sh      # GKE: 1 node svc + 2 node work
bash infra/03_images.sh       # build image Spark và Superset bằng Cloud Build
bash infra/04_platform.sh     # namespace, secret, Postgres, Spark Operator, History Server
tools/submit.sh smoke smoke.py --executors 2          # phải thấy "SMOKE OK"
bash infra/05_serving.sh      # Trino + Superset

python3 spark/jobs/download_openalex.py --dry-run     # xem subset sẽ chọn, không tải
tools/download.sh --tiers-gb 10,20,40                 # tải Works (3 tier) + Institutions/Topics/Sources
tools/download.sh --verify                            # so GCS với manifest đã lưu

tools/submit.sh bronze etl_bronze.py                  # JSONL.gz -> lake.bronze.works
tools/submit.sh silver etl_silver.py                  # -> lake.silver.* + lake.meta.dq_report
tools/submit.sh gold build_gold.py                    # -> lake.gold.* (dashboard)
tools/trino.sh -f sql/checks.sql                      # kiểm chứng, cột ok phải true

tools/submit.sh skew skew_profile.py
tools/submit.sh layouts build_layouts.py
tools/quiet.sh on                                     # tắt Trino worker + Superset khi đo
tools/submit.sh e1 bench.py -- --exp e1 --reps 3
tools/submit.sh e2 bench.py -- --exp e2 --reps 3
for n in 4 2 1; do tools/submit.sh e3-x$n bench.py --executors $n -- --exp e3 --reps 3; done
tools/submit.sh e4 bench.py -- --exp e4 --reps 3
tools/submit.sh e5 bench.py -- --exp e5 --reps 3
tools/submit.sh e6-clean bench.py -- --exp e6 --variant clean --reps 2
# 2 tab Cloud Shell: (1) tools/submit.sh e6-early bench.py -- --exp e6 --variant fault_early --reps 1
#                    (2) khi tab 1 in "executors=4": tools/chaos.sh e6-early <0,3 x thời gian clean, tính bằng giây>
# lặp lại với e6-late / fault_late / 0,7 x thời gian clean
tools/quiet.sh off
tools/export_results.sh                               # CSV + plan -> experiments/
tools/trino.sh -f sql/report_tables.sql > experiments/results/report_tables.txt   # bảng số liệu cho báo cáo
```

## Vận hành hằng ngày
```bash
tools/up.sh        # đầu buổi (3-5 phút)
tools/down.sh      # cuối buổi, BẮT BUỘC để không đốt credit
tools/ui.sh superset | history | trino | driver <app>
```

## Phiên bản đã pin
Spark 3.5.7 · Iceberg 1.10.0 · GCS connector hadoop3-2.2.21 · PostgreSQL 16 · Spark Operator chart 2.4.0 ·
Trino 476 (chart 1.40.0) · Superset 5.0.0
