#!/bin/sh
# Đặt số pod theo các luồng đang bật. Trên Windows dùng infra\bus.ps1 (gọi script này). Trong WSL, từ thư mục repo:
#   sh infra/bus.sh apply <stream 0|1> <batch 0|1> <grafana 0|1>   # đặt trạng thái cả 3 luồng
#   sh infra/bus.sh flags     # in trạng thái hiện tại: "<stream> <batch> <grafana>"
#   sh infra/bus.sh jobs      # số job Spark batch / task Airflow đang chạy
#   sh infra/bus.sh status
#   sh infra/bus.sh catchup   # luồng tính bù: nạp lịch chạy mới (gtfs_load.py sync) rồi tính bù dữ liệu bộ thu mà stream
#                             # chưa xử lý (catchup.py); in tiến độ. Stream phải đang tắt (bus.ps1 kiểm tra).
# Luồng stream: Kafka, Kafka Connect, forwarder, Spark Streaming. Luồng batch: Airflow (Spark job do Airflow tạo khi chạy).
# Grafana: giao diện. Kho dữ liệu (MinIO, TimescaleDB) bật khi có ít nhất một luồng.
# Thứ tự: tắt trước (bên đọc Kafka trước Kafka), bật sau (kho, Kafka, rồi bên đọc).
set -e
NS=busdelay

on() { [ "$(kubectl -n $NS get "$1" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)" -gt 0 ] 2>/dev/null && echo 1 || echo 0; }

case "$1" in
  flags) echo "$(on deployment/spark-streaming) $(on deployment/airflow-scheduler) $(on deployment/grafana)"; exit 0 ;;
  jobs)
    kubectl -n $NS get pods -l 'app=spark-batch' --field-selector=status.phase=Running --no-headers 2>/dev/null | wc -l
    exit 0 ;;
  status)
    kubectl -n $NS get statefulset,deployment -o custom-columns='THÀNH PHẦN:.metadata.name,MUỐN:.spec.replicas,SẴN SÀNG:.status.readyReplicas'
    echo "--- RAM từng pod"
    kubectl -n $NS top pod --no-headers 2>/dev/null | sort -k3 -h || true
    free -m | awk 'NR==2 {print "RAM trong WSL2: dùng " $3 " MB / " $2 " MB"}'
    exit 0 ;;
  catchup)
    # kho dữ liệu phải chạy (bật nếu đang tắt; bus.ps1 đưa về đúng trạng thái các luồng sau đó)
    for res in statefulset/minio statefulset/timescaledb; do
      kubectl -n $NS scale "$res" --replicas=1 >/dev/null
      kubectl -n $NS rollout status "$res" --timeout=600s >/dev/null
    done
    echo "[tiến độ] Bước 1/2: kiểm tra và nạp lịch chạy (GTFS)"
    MOUNT_BUSDATA=1 FOLLOW=1 sh spark/submit.sh gtfs_load.py sync || exit 1
    echo "[tiến độ] Bước 2/2: tính bù dữ liệu bộ thu mà stream chưa xử lý"
    MOUNT_BUSDATA=1 MOUNT_STATE=1 FOLLOW=1 SPARK_MASTER='local[2]' SPARK_DRIVER_MEMORY=2g DRIVER_POD_LIMIT=4Gi \
      sh spark/submit.sh catchup.py || exit 1
    sync; echo 3 > /proc/sys/vm/drop_caches
    exit 0 ;;
  apply) S=$2 B=$3 G=$4 ;;
  *) echo "Dùng: sh infra/bus.sh apply <stream> <batch> <grafana> | flags | jobs | status | catchup"; exit 1 ;;
esac

ANY=$(( S + B + G > 0 ? 1 : 0 ))
want() {
  case "$1" in
    statefulset/minio|statefulset/timescaledb) echo $ANY ;;
    statefulset/kafka) echo $(( S * 3 )) ;;
    deployment/connect|deployment/forwarder|deployment/spark-streaming) echo "$S" ;;
    deployment/airflow-*) echo "$B" ;;
    deployment/grafana) echo "$G" ;;
  esac
}
DOWN="deployment/spark-streaming deployment/forwarder deployment/connect statefulset/kafka deployment/airflow-api-server
      deployment/airflow-dag-processor deployment/airflow-scheduler deployment/grafana statefulset/timescaledb statefulset/minio"
UP="statefulset/minio statefulset/timescaledb statefulset/kafka deployment/connect deployment/forwarder deployment/spark-streaming
    deployment/airflow-scheduler deployment/airflow-dag-processor deployment/airflow-api-server deployment/grafana"

for res in $DOWN; do
  n=$(want "$res")
  [ "$n" -eq 0 ] || continue
  kubectl -n $NS get "$res" >/dev/null 2>&1 || continue
  [ "$(kubectl -n $NS get "$res" -o jsonpath='{.spec.replicas}')" -eq 0 ] && continue
  kubectl -n $NS scale "$res" --replicas=0 >/dev/null
  kubectl -n $NS wait --for=delete pod -l app="${res#*/}" --timeout=180s >/dev/null 2>&1 || true
  echo "tắt  $res"
done
for res in $UP; do
  n=$(want "$res")
  [ "$n" -gt 0 ] || continue
  kubectl -n $NS get "$res" >/dev/null 2>&1 || { echo "bỏ qua $res (chưa triển khai)"; continue; }
  kubectl -n $NS scale "$res" --replicas="$n" >/dev/null
  kubectl -n $NS rollout status "$res" --timeout=600s >/dev/null && echo "bật  $res ($n)"
done
# trả RAM cho Windows ngay: WSL2 giữ bộ nhớ đệm (page cache) rất lâu sau khi pod tắt (đo 14/12: 4,6 → 3,0 GB)
sync; echo 3 > /proc/sys/vm/drop_caches
