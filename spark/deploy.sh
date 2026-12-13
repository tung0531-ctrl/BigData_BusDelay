#!/bin/sh
# Đưa code Spark vào cụm (ConfigMap spark-apps). Chạy trong WSL, từ thư mục repo: sh spark/deploy.sh
set -e
kubectl apply -f infra/k8s/spark.yaml >/dev/null
ARGS="--from-file=spark/run.sh"
for f in spark/jobs/*.py; do ARGS="$ARGS --from-file=$f"; done
kubectl -n busdelay create configmap spark-apps $ARGS --dry-run=client -o yaml | kubectl apply -f -
