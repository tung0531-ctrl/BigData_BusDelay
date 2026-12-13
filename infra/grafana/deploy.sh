#!/bin/sh
# Nạp nguồn dữ liệu + dashboard vào cụm và khởi động lại Grafana. Chạy trong WSL, từ thư mục repo: sh infra/grafana/deploy.sh
set -e
kubectl -n busdelay create configmap grafana-provisioning \
  --from-file=infra/grafana/datasource.yaml --from-file=infra/grafana/dashboards.yaml \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl -n busdelay create configmap grafana-dashboards --from-file=infra/grafana/dashboards/ \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f infra/k8s/grafana.yaml
kubectl -n busdelay rollout restart deployment/grafana
kubectl -n busdelay rollout status deployment/grafana --timeout=300s
