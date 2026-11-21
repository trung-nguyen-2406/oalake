#!/usr/bin/env bash
# Xuất kết quả thí nghiệm + báo cáo chất lượng + plan ra thư mục experiments/ của repo để commit.
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
mkdir -p experiments/results experiments/plans
q() { kubectl -n "$NS" exec -i deploy/trino-coordinator -- trino --catalog lake --output-format CSV_HEADER --execute "$1"; }
q "SELECT * FROM lake.meta.bench_results ORDER BY ts"      > experiments/results/bench_results.csv
q "SELECT * FROM lake.meta.dq_report"                      > experiments/results/dq_report.csv
q "SELECT * FROM lake.meta.skew_summary"                   > experiments/results/skew_summary.csv
q "SELECT * FROM lake.meta.skew_topkeys"                   > experiments/results/skew_topkeys.csv
q "SELECT * FROM lake.meta.inst_per_work_dist"             > experiments/results/inst_per_work_dist.csv
q "SELECT * FROM lake.meta.layout_stats"                   > experiments/results/layout_stats.csv
gcloud storage cp -r "gs://$BUCKET/experiments/plans/*" experiments/plans/ >/dev/null
gcloud storage cp "gs://$BUCKET/raw/openalex/_manifest/selection.json" experiments/results/selection.json >/dev/null
wc -l experiments/results/*.csv
