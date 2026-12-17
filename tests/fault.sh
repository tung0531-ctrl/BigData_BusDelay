#!/bin/sh
# Gây lỗi từng thành phần trong lúc luồng stream đang chạy với dữ liệu thật, đo thời gian phục hồi.
# Dùng (WSL, thư mục repo, stream đang bật): sh tests/fault.sh <ca> ; ca: executor driver forwarder timescaledb db_off minio connect
#   kafka1 (giết broker đang làm controller leader), kafka2 (giết 2 broker cùng lúc)
# Phục hồi = mọi pod bị giết đã sẵn sàng lại VÀ mốc dữ liệu đủ (ready_ts) cách hiện tại dưới 90 giây, 3 lần đo liên tiếp.
# Sau khi chạy hết các ca: tests/reconcile.py đếm bản tin thiếu/trùng trong cả khoảng thử.
set -e
CASE=$1 MAX=${MAX:-900} OUT=${OUT:-/tmp/fault}; mkdir -p "$OUT"; K="kubectl -n busdelay"
lag() { $K exec timescaledb-0 -- sh -c 'PGPASSWORD="$BUSDELAY_DB_PASSWORD" psql -h 127.0.0.1 -U busdelay -d busdelay -tAc "select round(extract(epoch from now()-ready_ts)) from stream_progress"' 2>/dev/null || echo x; }
kill_pod() { $K delete pod "$@" --grace-period=0 --force >/dev/null 2>&1; }
case $CASE in
  executor)    SEL=spark-role=executor; ACT='kill_pod -l spark-role=executor' ;;
  driver)      SEL=app=spark-streaming; ACT='kill_pod -l app=spark-streaming' ;;
  forwarder)   SEL=app=forwarder; ACT='kill_pod -l app=forwarder' ;;
  connect)     SEL=app=connect; ACT='kill_pod -l app=connect' ;;
  minio)       SEL=app=minio; ACT='kill_pod minio-0' ;;
  timescaledb) SEL=app=timescaledb; ACT='kill_pod timescaledb-0' ;;
  db_off)      SEL=app=timescaledb; ACT='$K scale statefulset/timescaledb --replicas=0 >/dev/null; sleep 120; $K scale statefulset/timescaledb --replicas=1 >/dev/null' ;;
  kafka1|kafka2)
    SEL=app=kafka
    L=$($K exec kafka-0 -- /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status 2>/dev/null | awk '/LeaderId/ {print $2}')
    N=$(( (L + 1) % 3 ))
    [ $CASE = kafka1 ] && ACT="kill_pod kafka-$L" || ACT="kill_pod kafka-$L kafka-$N"
    sh tests/observer_pod.sh observer --topic "ft_$CASE" --seconds 240 --rate 100
    sleep 25; echo "controller leader: kafka-$L" ;;
  *) echo "ca không có"; exit 1 ;;
esac
want=$($K get pod -l $SEL --no-headers | wc -l); before=$(lag)
t0=$(date +%s); echo "$CASE bắt đầu $(date -u +%H:%M:%S) UTC, trễ trước khi lỗi: ${before}s, pod: $want"
echo "giay,san_sang,tre_s" > "$OUT/$CASE.csv"
( eval "$ACT" ) &
ok=0 max=0 up='' down=0; sleep 1
while :; do
  t=$(( $(date +%s) - t0 )); [ $t -gt "$MAX" ] && { echo "QUA $MAX giây chưa phục hồi"; break; }
  r=$($K get pod -l $SEL --no-headers 2>/dev/null | awk '{split($2,a,"/"); if (a[1]==a[2] && $3=="Running") n++} END {print n+0}'); l=$(lag)
  echo "$t,$r,$l" >> "$OUT/$CASE.csv"
  [ "$r" -lt "$want" ] && down=1
  [ $down = 1 ] && [ -z "$up" ] && [ "$r" -ge "$want" ] && up=$t
  case $l in ''|x|*[!0-9-]*) ok=0 ;; *) [ "$l" -gt $max ] && max=$l
    if [ "$l" -lt 90 ] && [ "$r" -ge "$want" ] && [ $t -gt "${MIN:-45}" ]; then ok=$((ok + 1)); else ok=0; fi ;; esac
  [ $ok -ge 3 ] && { echo "KETQUA $CASE: pod sẵn sàng lại sau ${up:-<2}s, số liệu trên màn hình trễ nhất ${max}s, trở lại bình thường sau ${t}s"; break; }
  sleep 2
done
wait
case $CASE in kafka*) $K wait --for=jsonpath='{.status.phase}'=Succeeded pod/observer --timeout=600s >/dev/null || true
  $K logs observer | tee "$OUT/$CASE.observer.log" ;; esac
