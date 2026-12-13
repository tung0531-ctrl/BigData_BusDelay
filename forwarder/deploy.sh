#!/bin/sh
# Đưa code forwarder vào cụm và khởi động lại pod. Chạy trong WSL, từ thư mục repo: sh forwarder/deploy.sh
set -e
kubectl -n busdelay create configmap forwarder-code \
  --from-file=collector/collector.py --from-file=forwarder/forwarder.py \
  --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f infra/k8s/forwarder.yaml
kubectl -n busdelay rollout restart deployment/forwarder
kubectl -n busdelay rollout status deployment/forwarder --timeout=300s
