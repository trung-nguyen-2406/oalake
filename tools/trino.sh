#!/usr/bin/env bash
# Chạy SQL trên Trino bằng CLI có sẵn trong pod coordinator.
#   tools/trino.sh "SELECT count(*) FROM silver.works"      hoặc      tools/trino.sh -f sql/checks.sql
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
if [ "${1:-}" = "-f" ]; then
  kubectl -n "$NS" exec -i deploy/trino-coordinator -- trino --catalog lake --output-format ALIGNED < "$2"
else
  kubectl -n "$NS" exec -i deploy/trino-coordinator -- trino --catalog lake --output-format ALIGNED --execute "$1"
fi
