#!/bin/sh
# Đặt số pod của từng thành phần theo phiên làm việc. Chạy trong WSL, từ thư mục repo:
#   sh infra/session.sh realtime|batch|test|status
# Trên Windows dùng infra\session.ps1 (tự giữ WSL2 chạy suốt phiên).
# Thành phần chưa triển khai thì bỏ qua. Thứ tự trong danh sách là thứ tự thao tác:
# tắt bên đọc Kafka trước rồi mới tắt Kafka; bật Kafka trước rồi mới bật bên đọc.
set -e
NS=busdelay

case "$1" in
  realtime|test)  # test = realtime; phát lại dữ liệu nhanh làm riêng
    AIRFLOW_OFF="deployment/airflow-scheduler=0 deployment/airflow-dag-processor=0 deployment/airflow-api-server=0"
    PLAN="$AIRFLOW_OFF statefulset/kafka=3 statefulset/minio=1 statefulset/timescaledb=1 deployment/connect=1 deployment/forwarder=1 deployment/spark-streaming=1 deployment/grafana=1" ;;
  batch)          # không cần Kafka; giữ kho dữ liệu cho phân tích, bật Airflow
    PLAN="deployment/spark-streaming=0 deployment/forwarder=0 deployment/connect=0 statefulset/kafka=0 statefulset/minio=1 statefulset/timescaledb=1 deployment/grafana=1 deployment/airflow-scheduler=1 deployment/airflow-dag-processor=1 deployment/airflow-api-server=1" ;;
  status)
    kubectl -n $NS get statefulset,deployment -o custom-columns='THÀNH PHẦN:.metadata.name,MUỐN:.spec.replicas,SẴN SÀNG:.status.readyReplicas'
    kubectl -n $NS top pod --no-headers 2>/dev/null || true
    free -m | awk 'NR==2 {print "RAM trong WSL2: dùng " $3 " MB / " $2 " MB"}'
    exit 0 ;;
  *) echo "Dùng: sh infra/session.sh realtime|batch|test|status"; exit 1 ;;
esac

for item in $PLAN; do
  res=${item%=*}; n=${item#*=}
  kubectl -n $NS get "$res" >/dev/null 2>&1 || { echo "bỏ qua $res (chưa triển khai)"; continue; }
  kubectl -n $NS scale "$res" --replicas="$n" >/dev/null
  if [ "$n" -gt 0 ]; then
    kubectl -n $NS rollout status "$res" --timeout=600s >/dev/null && echo "bật  $res ($n)"
  else
    kubectl -n $NS wait --for=delete pod -l app="${res#*/}" --timeout=180s >/dev/null 2>&1 || true
    echo "tắt  $res"
  fi
done
echo "Phiên $1 đã sẵn sàng."
