#!/bin/bash
# Xuất dữ liệu mẫu từ TimescaleDB trong cụm (phải đang chạy). Chạy trong WSL, từ thư mục repo: bash demo/export_sample.sh
# Ra: demo/data/<SAMPLE_FILE> (không đưa vào git) và cập nhật SAMPLE_SHA256 trong demo/sample.env.
# T1 phải là mốc 5 phút có trong bảng status_snapshot và trước lúc stream bị ngắt (dữ liệu và cảnh báo đều đã đủ tới đó).
set -eo pipefail
T0='2026-12-13 00:00 America/New_York'
T1='2026-12-14 14:05 America/New_York'
. demo/sample.env
OUT=demo/data/$SAMPLE_FILE
mkdir -p demo/data
COUNTS=$(mktemp) SQL=$(mktemp)
trap 'rm -f "$COUNTS" "$SQL"' EXIT
in_db() { kubectl -n busdelay exec timescaledb-0 -- "$@"; }
copy() {  # bảng, điều kiện
  local cols
  cols=$(in_db psql -U postgres -d busdelay -Atc "select string_agg(quote_ident(column_name), ',' order by ordinal_position)
    from information_schema.columns where table_schema = 'public' and table_name = '$1'")
  echo "COPY public.$1 ($cols) FROM stdin;"
  in_db psql -U postgres -d busdelay -v ON_ERROR_STOP=1 -c "COPY (SELECT $cols FROM public.$1 WHERE $2) TO STDOUT"
  echo '\.'
  in_db psql -U postgres -d busdelay -Atc "select 'public.$1 ' || count(*) from public.$1 where $2" >> "$COUNTS"
}
export_all() {
  echo "-- Dữ liệu mẫu BusDelay, $T0 -> $T1. Nguồn: MBTA/MassDOT; thời tiết: Open-Meteo.com (CC BY 4.0)"
  echo "BEGIN;"
  copy vehicle_position "ts between '$T0' and '$T1'"
  copy delay_event "ts between '$T0' and '$T1'"
  copy stop_passage "passed_ts between '$T0' and '$T1'"
  copy alert "started_at between '$T0' and '$T1'"
  copy status_snapshot "ts between '$T0' and '$T1'"
  copy gtfs_stop true
  copy trip_last_stop true
  copy trip_terminal true
  copy report_route_hour_year true
  echo "UPDATE public.stream_progress SET ready_ts = '$T1', updated_at = '$T1';"
  echo "COMMIT;"
  # các bảng báo cáo do Spark Batch tạo, không có trong busdelay_schema.sql nên xuất cả cấu trúc
  in_db pg_dump -U postgres -d busdelay --no-owner --no-acl -t 'public.report_*' \
    -T public.report_route_hour -T public.report_route_hour_year
}
# kubectl exec làm rơi phần đuôi mà vẫn báo thành công khi bên nhận đọc chậm (nối thẳng vào gzip: hỏng 3/4 lần, 16/12):
# ghi ra file trước, so số dòng với database, rồi mới nén
export_all > "$SQL"
missing=$(awk '/^COPY /{t=$2; n=0; f=1; next} f && $0=="\\."{print t, n; f=0; next} f{n++}
  /PostgreSQL database dump complete/{print "pg_dump xong"}' "$SQL" | grep -vxFf - <(cat "$COUNTS"; echo "pg_dump xong") || true)
[ -z "$missing" ] || { echo "File xuất bị thiếu dữ liệu, chạy lại. Số dòng đúng phải là:"; echo "$missing"; exit 1; }
gzip -9 -n < "$SQL" > "$OUT"
sed -i "s/^SAMPLE_SHA256=.*/SAMPLE_SHA256=$(sha256sum "$OUT" | cut -d' ' -f1)/" demo/sample.env
ls -l "$OUT"; cat demo/sample.env
