#!/bin/sh
# Cài/cập nhật Airflow bằng Helm chart chính thức. Chạy trong WSL, từ thư mục repo: sh infra/airflow/install.sh
set -e
export KUBECONFIG="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"   # helm không tự biết file cấu hình của k3s
sh infra/k8s/secrets.sh >/dev/null
sed "s#REPO/airflow#$(pwd)/airflow#" infra/k8s/airflow-volumes.yaml | kubectl apply -f - >/dev/null
helm repo add apache-airflow https://airflow.apache.org >/dev/null 2>&1 || true
PW=$(tr -d '\r' < infra/secrets.local.env | sed -n 's/^AIRFLOW_ADMIN_PASSWORD=//p')
helm upgrade --install airflow apache-airflow/airflow --version 1.22.0 -n busdelay \
  -f infra/airflow/values.yaml --set-string createUserJob.defaultUser.password="$PW" \
  --timeout 20m --wait
kubectl -n busdelay get deploy,statefulset -l release=airflow
