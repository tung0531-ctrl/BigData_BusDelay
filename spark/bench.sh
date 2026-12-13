#!/bin/sh
# Kiểm thử tải trong phiên test (Kafka đang bật). Chạy trong WSL, từ thư mục repo: sh spark/bench.sh "1 2 3"
# 1) Kafka: 200.000 bản tin ~1 KB, acks=all, topic thử 3 partition x 3 bản sao.
# 2) Spark: bench_stream.py trên toàn bộ dữ liệu trong Kafka với lần lượt 1, 2, 3... executor; lấy mẫu RAM mỗi 10 giây.
# Job streaming thật được tạm tắt khi đo, bật lại khi xong (dữ liệu vẫn nằm trong Kafka, không mất).
set -e
EXECS=${1:-"1 2 3"}
K="kubectl -n busdelay exec kafka-0 -- /opt/kafka/bin"
echo "===== Kafka producer"
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic perf_test \
  --partitions 3 --replication-factor 3 --config min.insync.replicas=2 >/dev/null 2>&1
$K/kafka-producer-perf-test.sh --topic perf_test --num-records 200000 --record-size 1000 --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all compression.type=zstd 2>/dev/null | tail -1
$K/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic perf_test >/dev/null 2>&1

kubectl -n busdelay scale deployment/spark-streaming --replicas=0 >/dev/null
kubectl -n busdelay wait --for=delete pod -l app=spark-streaming --timeout=120s >/dev/null 2>&1 || true
sh spark/deploy.sh >/dev/null
for n in $EXECS; do
  echo "===== Spark: $n executor"
  ( while true; do kubectl -n busdelay top pod --no-headers 2>/dev/null | grep -E 'spark-bench|bench-stream' \
      | awk '{m=$3; sub("Mi","",m); s+=m} END {if (s) print s}'; sleep 10; done ) > /tmp/mem_$n.txt &
  MON=$!
  SPARK_EXECUTORS=$n SPARK_DRIVER_MEMORY=1536m DRIVER_POD_LIMIT=2560Mi sh spark/submit.sh bench_stream.py "e$n" 2>&1 \
    | grep -E 'BENCH|Traceback|Error:' || echo "lần chạy $n executor lỗi"
  kill $MON
  echo "RAM tổng driver + executor lớn nhất: $(sort -n /tmp/mem_$n.txt | tail -1) MiB; RAM WSL2: $(free -m | awk 'NR==2 {print $3}') MiB"
  sh infra/k8s/mc.sh rm --recursive --force "m/checkpoints/bench/e$n" >/dev/null 2>&1 || true
done
kubectl -n busdelay scale deployment/spark-streaming --replicas=1 >/dev/null && echo "đã bật lại job streaming"
