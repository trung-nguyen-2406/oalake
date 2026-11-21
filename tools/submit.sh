#!/usr/bin/env bash
# Chạy 1 job PySpark trên cụm rồi in log driver cho tới khi xong.
#   tools/submit.sh <tên-app> <file.py> [--executors N] [--conf k=v]... [-- tham-số-của-job]
# Ví dụ: tools/submit.sh bronze etl_bronze.py -- --tiers 1 --limit-files 2
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh

NAME="$1"; SCRIPT="$2"; shift 2
EXECUTORS=4; EXEC_CORES=2; EXEC_CORE_REQ="1400m"; EXEC_MEM="9g"; EXEC_OVERHEAD="1500m"
EXTRA_CONF=(); JOB_ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --executors) EXECUTORS="$2"; shift 2;;
    --conf) EXTRA_CONF+=("$2"); shift 2;;
    --) shift; JOB_ARGS=("$@"); break;;
    *) echo "tham số lạ: $1" >&2; exit 2;;
  esac
done

tools/sync_jobs.sh
mkdir -p logs .rendered
YAML=".rendered/${NAME}.yaml"

{
cat <<YAML
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: ${NAME}
  namespace: ${NS}
spec:
  type: Python
  pythonVersion: "3"
  mode: cluster
  image: ${SPARK_IMAGE}
  imagePullPolicy: Always
  mainApplicationFile: local:///opt/lake/jobs/${SCRIPT}
  sparkVersion: "3.5.7"
  timeToLiveSeconds: 172800
  restartPolicy:
    type: Never
YAML
if [ ${#JOB_ARGS[@]} -gt 0 ]; then
  echo "  arguments:"
  for a in "${JOB_ARGS[@]}"; do printf '    - "%s"\n' "$a"; done
fi
cat <<YAML
  sparkConf:
    # --- Iceberg: catalog "lake" lưu trong Postgres, dữ liệu ở GCS ---
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog"
    "spark.sql.catalog.lake.catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog"
    "spark.sql.catalog.lake.uri": "jdbc:postgresql://postgres.lake.svc.cluster.local:5432/iceberg"
    "spark.sql.catalog.lake.jdbc.user": "lake"
    "spark.sql.catalog.lake.jdbc.password": "lakepass"
    # Trino mặc định đọc catalog JDBC theo schema V1 (có cột iceberg_type); Iceberg mặc định tạo V0 -> ép V1.
    "spark.sql.catalog.lake.jdbc.schema-version": "V1"
    "spark.sql.catalog.lake.warehouse": "gs://${BUCKET}/warehouse"
    "spark.sql.defaultCatalog": "lake"
    # --- GCS connector ---
    "spark.hadoop.fs.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
    "spark.hadoop.fs.AbstractFileSystem.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"
    "spark.hadoop.google.cloud.auth.service.account.enable": "true"
    "spark.hadoop.google.cloud.auth.service.account.json.keyfile": "/etc/gcp/key.json"
    # --- Event log cho History Server (bằng chứng DAG / plan) ---
    "spark.eventLog.enabled": "true"
    "spark.eventLog.dir": "gs://${BUCKET}/spark-events"
    "spark.eventLog.logStageExecutorMetrics": "true"
    # --- Mặc định chung ---
    "spark.sql.shuffle.partitions": "200"
    "spark.sql.session.timeZone": "UTC"
    "spark.ui.retainedJobs": "5000"
    "spark.ui.retainedStages": "5000"
    "spark.sql.ui.retainedExecutions": "2000"
YAML
for c in "${EXTRA_CONF[@]:-}"; do
  [ -z "$c" ] && continue
  printf '    "%s": "%s"\n' "${c%%=*}" "${c#*=}"
done
cat <<YAML
  volumes:
    - name: gcp-key
      secret:
        secretName: gcp-key
    - name: jobs
      configMap:
        name: spark-jobs
  driver:
    cores: 1
    coreRequest: "500m"
    memory: "3g"
    serviceAccount: spark
    nodeSelector:
      pool: svc
    env:
      - {name: GOOGLE_APPLICATION_CREDENTIALS, value: /etc/gcp/key.json}
      - {name: LAKE_BUCKET, value: "${BUCKET}"}
    volumeMounts:
      - {name: gcp-key, mountPath: /etc/gcp, readOnly: true}
      - {name: jobs, mountPath: /opt/lake/jobs}
  executor:
    instances: ${EXECUTORS}
    cores: ${EXEC_CORES}
    coreRequest: "${EXEC_CORE_REQ}"
    memory: "${EXEC_MEM}"
    memoryOverhead: "${EXEC_OVERHEAD}"
    nodeSelector:
      pool: work
    env:
      - {name: GOOGLE_APPLICATION_CREDENTIALS, value: /etc/gcp/key.json}
      - {name: LAKE_BUCKET, value: "${BUCKET}"}
    volumeMounts:
      - {name: gcp-key, mountPath: /etc/gcp, readOnly: true}
      - {name: jobs, mountPath: /opt/lake/jobs}
YAML
} > "$YAML"

kubectl -n "$NS" delete sparkapplication "$NAME" --ignore-not-found --wait=true >/dev/null
kubectl apply -f "$YAML"

echo ">> chờ driver pod ${NAME}-driver ..."
for i in $(seq 1 120); do
  phase=$(kubectl -n "$NS" get pod "${NAME}-driver" -o jsonpath='{.status.phase}' 2>/dev/null || true)
  [ "$phase" = "Running" ] || [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ] && break
  sleep 5
done
LOG="logs/${NAME}-$(date +%Y%m%d-%H%M%S).log"
kubectl -n "$NS" logs -f "${NAME}-driver" | tee "$LOG" || true

state=""
for i in $(seq 1 30); do
  state=$(kubectl -n "$NS" get sparkapplication "$NAME" -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)
  [ "$state" = "COMPLETED" ] || [ "$state" = "FAILED" ] && break
  sleep 4
done
echo ">> ${NAME}: ${state:-UNKNOWN}  (log: $LOG)"
[ "$state" = "COMPLETED" ]
