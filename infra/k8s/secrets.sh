#!/bin/sh
# Tạo (hoặc cập nhật) các Secret trong cụm từ infra/secrets.local.env. File đó chỉ có trên máy, không lên GitHub.
# Chạy trong WSL, từ thư mục repo: sh infra/k8s/secrets.sh
set -e
ENV=infra/secrets.local.env
[ -f "$ENV" ] || { echo "Thiếu $ENV"; exit 1; }
get() { tr -d '\r' < "$ENV" | sed -n "s/^$1=//p"; }
apply() { kubectl -n busdelay create secret generic "$@" --dry-run=client -o yaml | kubectl apply -f -; }
# $1: tên Secret, $2: mẫu tên biến cần lấy (giữ nguyên tên biến làm khóa)
make_secret() {
  tr -d '\r' < "$ENV" | grep -E "$2" > /tmp/secret.env
  apply "$1" --from-env-file=/tmp/secret.env
  rm -f /tmp/secret.env
}
make_secret minio-root '^MINIO_ROOT_'
make_secret timescaledb '^(POSTGRES_PASSWORD|BUSDELAY_DB_PASSWORD|AIRFLOW_DB_PASSWORD|GRAFANA_DB_PASSWORD)='
make_secret grafana '^(GRAFANA_ADMIN_PASSWORD|GRAFANA_DB_PASSWORD)='
# Airflow: tên khóa theo yêu cầu của Helm chart
apply airflow-metadata \
  --from-literal=connection="postgresql://airflow:$(get AIRFLOW_DB_PASSWORD)@timescaledb.busdelay.svc:5432/airflow?sslmode=disable"
apply airflow-fernet --from-literal=fernet-key="$(get AIRFLOW_FERNET_KEY)"
apply airflow-api-secret --from-literal=api-secret-key="$(get AIRFLOW_API_SECRET)"
apply airflow-jwt --from-literal=jwt-secret="$(get AIRFLOW_JWT_SECRET)"
