#!/usr/bin/env bash
# Chạy downloader như một Kubernetes Job trong cụm (S3 public -> GCS, không qua máy cá nhân).
#   tools/download.sh [tham số của download_openalex.py]
# Ví dụ: tools/download.sh --tiers-gb 1          (pilot ~1 GB)
#        tools/download.sh --tiers-gb 10,20,30   (đầy đủ)
set -euo pipefail
cd "$(dirname "$0")/.." && source env.sh
tools/sync_jobs.sh
ARGS=""
for a in "$@"; do ARGS="${ARGS}, \"${a}\""; done
kubectl -n "$NS" delete job oa-download --ignore-not-found --wait=true >/dev/null
cat <<YAML | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: oa-download
  namespace: ${NS}
spec:
  backoffLimit: 2
  ttlSecondsAfterFinished: 172800
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: dl
          image: ${SPARK_IMAGE}
          imagePullPolicy: Always
          command: ["python3", "-u", "/opt/lake/jobs/download_openalex.py", "--bucket", "${BUCKET}"${ARGS}]
          env:
            - {name: GOOGLE_APPLICATION_CREDENTIALS, value: /etc/gcp/key.json}
          resources:
            requests: {cpu: 500m, memory: 1Gi}
            limits: {memory: 4Gi}
          volumeMounts:
            - {name: gcp-key, mountPath: /etc/gcp, readOnly: true}
            - {name: jobs, mountPath: /opt/lake/jobs}
      volumes:
        - name: gcp-key
          secret: {secretName: gcp-key}
        - name: jobs
          configMap: {name: spark-jobs}
YAML
kubectl -n "$NS" wait --for=condition=Ready pod -l job-name=oa-download --timeout=300s || true
mkdir -p logs
kubectl -n "$NS" logs -f job/oa-download | tee "logs/download-$(date +%Y%m%d-%H%M%S).log"
# Trả mã lỗi khác 0 nếu Job thất bại (để e2e_check.sh biết)
kubectl -n "$NS" wait --for=condition=complete job/oa-download --timeout=120s
