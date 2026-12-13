#!/bin/sh
# Tạo topic của dự án (chạy lại nhiều lần không sao). Chạy trong WSL: sh infra/k8s/kafka-topics.sh
set -e
K="kubectl -n busdelay exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
for t in vehicle_positions trip_updates dead_letter; do
  $K --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 3 \
     --config min.insync.replicas=2 --config retention.ms=259200000   # giữ 3 ngày
done
$K --describe
