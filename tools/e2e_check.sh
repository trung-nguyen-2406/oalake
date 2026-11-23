#!/usr/bin/env bash
# Chạy TOÀN BỘ luồng trên dữ liệu nhỏ (~1 GB) và in PASS/FAIL từng bước (30-45 phút).
#   tools/e2e_check.sh           mốc M1 (19/11): GHI ĐÈ bronze/silver/gold bằng dữ liệu thử. Chỉ chạy TRƯỚC P3-P6.
#   tools/e2e_check.sh --quick   sau khi đã có dữ liệu 30 GB (sáng hôm trình bày): chỉ đọc, không ghi đè gì.
# Dừng ở bước FAIL đầu tiên; log từng bước ở logs/e2e-<bước>.log
set -uo pipefail
cd "$(dirname "$0")/.." && source env.sh
mkdir -p logs
step() {
  local name="$1"; shift
  printf '%-10s ... ' "$name"
  if "$@" > "logs/e2e-${name}.log" 2>&1; then echo "PASS"
  else echo "FAIL  -> xem logs/e2e-${name}.log (30 dòng cuối):"; tail -30 "logs/e2e-${name}.log"; exit 1; fi
}
no_false() { tools/trino.sh -f sql/checks.sql | tee /dev/stderr | { ! grep -qw false; }; }
superset_ok() { kubectl -n "$NS" exec deploy/superset -- python -c \
  "import urllib.request;assert urllib.request.urlopen('http://localhost:8088/health').read().strip()==b'OK'"; }

step smoke    tools/submit.sh smoke smoke.py --executors 2
if [ "${1:-}" = "--quick" ]; then
  step checks   no_false
  step trino    tools/trino.sh "SELECT count(*) FROM lake.gold.field_country_year"
  step superset superset_ok
  echo "E2E OK (quick)"; exit 0
fi
if tools/trino.sh "SELECT count(*) FROM lake.silver.works" 2>/dev/null | grep -qE "[0-9]{8,}"; then
  echo "!! silver.works đã có >= 10 triệu dòng (dữ liệu 30 GB). Chạy bản đầy đủ sẽ ghi đè. Dùng: tools/e2e_check.sh --quick" >&2
  exit 1
fi
step download tools/download.sh --tiers-gb 1
step verify   tools/download.sh --verify
step bronze   tools/submit.sh bronze etl_bronze.py --executors 2 -- --limit-files 3
step silver   tools/submit.sh silver etl_silver.py --executors 2
step gold     tools/submit.sh gold build_gold.py --executors 2
step checks   no_false
step skew     tools/submit.sh skew skew_profile.py --executors 2
step layouts  tools/submit.sh layouts build_layouts.py --executors 2
step bench    tools/submit.sh e2e-bench bench.py --executors 2 -- --exp e1 --reps 1 \
                --only a_broadcast,b_spj --table lake.meta.bench_smoke
step trino    tools/trino.sh "SELECT count(*) FROM lake.gold.field_country_year"
step superset superset_ok
echo "E2E OK: raw -> bronze -> silver -> gold -> Trino -> Superset và harness benchmark đều chạy."
