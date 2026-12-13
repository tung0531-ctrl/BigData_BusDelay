#!/bin/sh
# Tạo (hoặc cập nhật) Secret trong cụm từ infra/secrets.local.env. File đó chỉ có trên máy, không lên GitHub.
# Chạy trong WSL, từ thư mục repo: sh infra/k8s/secrets.sh
set -e
ENV=infra/secrets.local.env
[ -f "$ENV" ] || { echo "Thiếu $ENV"; exit 1; }
tr -d '\r' < "$ENV" | grep -E '^MINIO_' > /tmp/minio.env
kubectl -n busdelay create secret generic minio-root --from-env-file=/tmp/minio.env \
  --dry-run=client -o yaml | kubectl apply -f -
rm -f /tmp/minio.env
