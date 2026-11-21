#!/usr/bin/env bash
# Mở UI qua port-forward. Trong Cloud Shell: bấm Web Preview -> Change port -> nhập cổng in ra.
#   tools/ui.sh superset | history | trino | driver <tên-app>
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
case "${1:-}" in
  superset) echo "cổng 8088"; kubectl -n "$NS" port-forward svc/superset 8088:8088;;
  history)  echo "cổng 18080"; kubectl -n "$NS" port-forward svc/spark-history 18080:18080;;
  trino)    echo "cổng 8080"; kubectl -n "$NS" port-forward svc/trino 8080:8080;;
  driver)   echo "cổng 4040"; kubectl -n "$NS" port-forward "pod/${2}-driver" 4040:4040;;
  *) echo "dùng: tools/ui.sh superset|history|trino|driver <app>" >&2; exit 2;;
esac
