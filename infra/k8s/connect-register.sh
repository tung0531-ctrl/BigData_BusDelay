#!/bin/sh
# Đăng ký (hoặc cập nhật) connector s3-raw từ connect-s3-raw.json, rồi in trạng thái.
# Chạy trong WSL, từ thư mục repo: sh infra/k8s/connect-register.sh
#   File Parquet nằm ở MinIO: raw/topics/<topic>/date=YYYY-MM-DD/hour=HH/ (giờ UTC theo fetched_at).
set -e
kubectl -n busdelay port-forward svc/connect 18083:8083 >/dev/null 2>&1 &
PF=$!
trap 'kill $PF' EXIT
for _ in $(seq 1 30); do curl -sf http://localhost:18083/ >/dev/null && break; sleep 1; done
curl -sf -X PUT -H 'Content-Type: application/json' --data @infra/k8s/connect-s3-raw.json \
  http://localhost:18083/connectors/s3-raw/config >/dev/null
sleep 5
curl -s http://localhost:18083/connectors/s3-raw/status; echo
