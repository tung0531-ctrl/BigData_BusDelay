#!/bin/sh
# Đo khả năng mở rộng của Spark Batch: job phân tích lịch sử thật (bản sao ghi vào database loadtest), 1/2/4 executor x cỡ dữ liệu.
# Cần: minio, timescaledb đang chạy; Kafka và stream tắt (RAM). Dùng: sh tests/batch.sh ["<executor...>"] ["<năm đầu>-<năm cuối> ..."]
set -e
K="kubectl -n busdelay"; T=$(mktemp -d); cp spark/jobs/*.py spark/run.sh "$T"; python3 tests/patch_jobs.py "$T"
$K create configmap spark-apps-test --from-file="$T" --dry-run=client -o yaml | kubectl apply --server-side --force-conflicts -f - >/dev/null
for r in ${2:-2026-2026 2024-2026 2020-2026}; do for e in ${1:-1 2 4}; do
  APPS_CM=spark-apps-test SPARK_EXECUTORS=$e SPARK_EXTRA_CONF="${CONF:---conf spark.executor.memoryOverhead=512m}" \
    sh spark/submit.sh load_history.py "${r%-*}" "${r#*-}" 2>&1 | grep -E 'BENCH_BATCH|Error|Exception' | tail -2 || echo "lỗi: $r, $e executor"
done; done
