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
in_db() { kubectl -n busdelay exec timescaledb-0 -- "$@"; }
copy() {  # bảng, điều kiện
  local cols
  cols=$(in_db psql -U postgres -d busdelay -Atc "select string_agg(quote_ident(column_name), ',' order by ordinal_position)
    from information_schema.columns where table_schema = 'public' and table_name = '$1'")
  echo "COPY public.$1 ($cols) FROM stdin;"
  in_db psql -U postgres -d busdelay -v ON_ERROR_STOP=1 -c "COPY (SELECT $cols FROM public.$1 WHERE $2) TO STDOUT"
  echo '\.'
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
# bảng nào dừng trước T1 quá 2 phút thì dữ liệu chưa đủ: không xuất (16/12 từng thiếu 17 phút cuối của delay_event)
late=$(in_db psql -U postgres -d busdelay -Atc "select b from (select 'vehicle_position' b, max(ts) m from vehicle_position where ts <= '$T1'
  union all select 'delay_event', max(ts) from delay_event where ts <= '$T1'
  union all select 'stop_passage', max(passed_ts) from stop_passage where passed_ts <= '$T1') x where m is null or m < '$T1'::timestamptz - interval '2 minutes'")
[ -z "$late" ] || { echo "Dữ liệu chưa đủ tới $T1 ở bảng:" $late; exit 1; }
export_all | gzip -9 -n > "$OUT"
sed -i "s/^SAMPLE_SHA256=.*/SAMPLE_SHA256=$(sha256sum "$OUT" | cut -d' ' -f1)/" demo/sample.env
ls -l "$OUT"; cat demo/sample.env
