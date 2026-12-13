#!/bin/sh
# Tạo (hoặc cập nhật) các Secret trong cụm từ infra/secrets.local.env. File đó chỉ có trên máy, không lên GitHub.
# Chạy trong WSL, từ thư mục repo: sh infra/k8s/secrets.sh
set -e
ENV=infra/secrets.local.env
[ -f "$ENV" ] || { echo "Thiếu $ENV"; exit 1; }
# $1: tên Secret, $2: mẫu tên biến cần lấy
make_secret() {
  tr -d '\r' < "$ENV" | grep -E "$2" > /tmp/secret.env
  kubectl -n busdelay create secret generic "$1" --from-env-file=/tmp/secret.env \
    --dry-run=client -o yaml | kubectl apply -f -
  rm -f /tmp/secret.env
}
make_secret minio-root '^MINIO_ROOT_'
make_secret timescaledb '^(POSTGRES_PASSWORD|BUSDELAY_DB_PASSWORD|AIRFLOW_DB_PASSWORD|GRAFANA_DB_PASSWORD)='
make_secret grafana '^(GRAFANA_ADMIN_PASSWORD|GRAFANA_DB_PASSWORD)='
