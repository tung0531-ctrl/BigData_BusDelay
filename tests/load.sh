#!/bin/sh
# Thử tải luồng thời gian thực với job thật (bản sao ghi vào database loadtest). Cần: minio, timescaledb, kafka đang chạy; stream thật đang tắt.
# Dùng (WSL, thư mục repo): sh tests/load.sh <tên lần chạy> <số executor> <bản tin/lô/topic> "<bậc tải>" [giây mỗi bậc]
# Kết quả: $OUT/<tên>.gen.log và .spark.log; phân tích bằng tests/load_report.py.
set -e
RUN=$1 EX=$2 CAP=$3 STEPS=$4 SECS=${5:-90}
DAY=${LOAD_DAY:-2026-12-16} HOUR=${LOAD_HOUR:-11} OUT=${OUT:-/tmp/loadtest}
mkdir -p "$OUT"; K="kubectl -n busdelay"
PSQL='PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U postgres -q'
db() { $K exec -i timescaledb-0 -- sh -c 'PGPASSWORD="$BUSDELAY_DB_PASSWORD" psql -h 127.0.0.1 -U busdelay -d loadtest -v ON_ERROR_STOP=1 -q'; }
if ! $K exec timescaledb-0 -- sh -c "$PSQL -tAc \"select 1 from pg_database where datname='loadtest'\"" | grep -q 1; then
  $K exec timescaledb-0 -- sh -c "$PSQL -c 'create database loadtest owner busdelay'; $PSQL -d loadtest -c 'create extension if not exists timescaledb'"
  db < infra/sql/busdelay_schema.sql; db < infra/sql/dashboard.sql
fi
echo "truncate vehicle_position, stop_passage, delay_event, route_delay_1m, alert, alert_candidate, status_snapshot, stream_progress" | db
T=$(mktemp -d); cp spark/jobs/*.py spark/run.sh "$T"; LOAD_RUN=$RUN LOAD_CAP=$CAP LOAD_DAY=$DAY python3 tests/patch_jobs.py "$T"
$K create configmap spark-apps-test --from-file="$T" --dry-run=client -o yaml | kubectl apply --server-side --force-conflicts -f - >/dev/null
$K create configmap loadgen-code --from-file=tests/load_gen.py --from-file=collector/collector.py --from-file=forwarder/forwarder.py \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
$K delete pod loadgen --ignore-not-found >/dev/null
kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: loadgen, namespace: busdelay}
spec:
  restartPolicy: Never
  initContainers:
  - name: deps
    image: python:3.13-slim
    command: [pip, install, --quiet, --no-cache-dir, --target, /deps, confluent-kafka==2.16.2]
    volumeMounts: [{name: deps, mountPath: /deps}]
  containers:
  - name: gen
    image: python:3.13-slim
    command: [python, -u, /code/load_gen.py, --day, "$DAY", --hour, "$HOUR", --steps, "$STEPS", --seconds, "$SECS", --rest, "${REST:-60}", --suffix, "$RUN"]
    env: [{name: PYTHONPATH, value: "/deps:/code"}]
    volumeMounts: [{name: code, mountPath: /code}, {name: deps, mountPath: /deps}, {name: data, mountPath: /data, readOnly: true}]
  volumes:
  - {name: code, configMap: {name: loadgen-code}}
  - {name: deps, emptyDir: {}}
  - {name: data, hostPath: {path: /bus_data, type: Directory}}
EOF
$K wait --for=condition=Ready pod/loadgen --timeout=300s >/dev/null
until $K logs loadgen 2>/dev/null | grep -q SAN_SANG; do sleep 1; done
# cùng giới hạn bộ nhớ với infra/k8s/spark-streaming.yaml
CONF="--conf spark.sql.ui.retainedExecutions=10 --conf spark.ui.retainedJobs=20 --conf spark.ui.retainedStages=20 --conf spark.ui.retainedTasks=500 --conf spark.streaming.ui.retainedBatches=10 --conf spark.executorEnv.MALLOC_ARENA_MAX=2 --conf spark.executor.memoryOverhead=896m"
APPS_CM=spark-apps-test SPARK_EXECUTORS=$EX SPARK_DRIVER_MEMORY=1280m DRIVER_POD_LIMIT=2560Mi SPARK_EXTRA_CONF="$CONF" \
  sh spark/submit.sh load_stream.py >/dev/null 2>&1 &
sleep 5; JOB=$($K get job -l app=spark-batch --sort-by=.metadata.creationTimestamp -o name | tail -1)
[ -n "$JOB" ] || JOB=$($K get job --sort-by=.metadata.creationTimestamp -o name | grep load-stream | tail -1)
until [ "$($K logs "$JOB" 2>/dev/null | grep -c PROGRESS)" -ge 4 ]; do
  sleep 3; [ "$($K get "$JOB" -o jsonpath='{.status.failed}')" = 1 ] && { $K logs "$JOB" | tail -30; exit 1; }
done
echo "job đã chạy, bắt đầu phát tải: $STEPS"
( while $K get "$JOB" >/dev/null 2>&1; do $K top pod --no-headers 2>/dev/null | grep -E 'load-stream|kafka-|timescaledb' | awk -v t="$(date +%s)" '{print t,$0}'; sleep 10; done ) > "$OUT/$RUN.top.log" &
MON=$!
$K exec loadgen -- touch /tmp/go
$K wait --for=jsonpath='{.status.phase}'=Succeeded pod/loadgen --timeout=3600s >/dev/null || $K logs loadgen | tail -5
$K logs loadgen > "$OUT/$RUN.gen.log"; $K logs "$JOB" | grep -E '^PROGRESS|Dữ liệu|lỗi' > "$OUT/$RUN.spark.log"
kill $MON 2>/dev/null || true
$K delete "$JOB" pod/loadgen >/dev/null
for t in lt_vp_$RUN lt_tu_$RUN; do $K exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $t; done
sh infra/k8s/mc.sh rm --recursive --force "m/checkpoints/loadtest/$RUN" >/dev/null 2>&1 || true
echo "XONG $RUN: $OUT/$RUN.*.log"
