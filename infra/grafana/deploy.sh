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
# Plugin Business Charts (ECharts) cho biểu đồ phóng to bằng con lăn (15/12). Cài một lần vào ổ dữ liệu của Grafana (cần mạng),
# rồi khởi động lại để Grafana nạp; các lần sau đã có thì bỏ qua (Grafana không tự tải plugin lúc khởi động).
if ! kubectl -n busdelay exec deploy/grafana -- test -d /var/lib/grafana/plugins/volkovlabs-echarts-panel; then
  kubectl -n busdelay exec deploy/grafana -- grafana cli --pluginsDir /var/lib/grafana/plugins plugins install volkovlabs-echarts-panel 7.3.0
  kubectl -n busdelay rollout restart deployment/grafana
  kubectl -n busdelay rollout status deployment/grafana --timeout=300s
fi
