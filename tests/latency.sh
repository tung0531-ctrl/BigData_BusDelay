#!/bin/sh
# Đo độ trễ đầu cuối của luồng trực tiếp: mỗi ~1,5 giây hỏi CSDL lần tải mới nhất đã có trong bảng và mốc dữ liệu đủ (ready_ts).
# Dùng (WSL, stream đang bật): sh tests/latency.sh [giây đo, mặc định 900]. In p50/p95/max: thu -> bảng vị trí, thu -> màn hình.
S=${1:-900}; OUT=${OUT:-/tmp}/latency.csv
kubectl -n busdelay exec -i timescaledb-0 -- sh -c 'PGPASSWORD="$BUSDELAY_DB_PASSWORD" psql -h 127.0.0.1 -U busdelay -d busdelay -qtAF,' > "$OUT" <<EOF
\set ON_ERROR_STOP 1
select extract(epoch from clock_timestamp()), (select extract(epoch from max(fetched_at)) from vehicle_position where ts > now() - interval '10 minutes'), (select extract(epoch from ready_ts) from stream_progress) from generate_series(1,1) \watch interval=1.5 count=$((S * 2 / 3))
EOF
python3 - "$OUT" <<'P'
import sys
rows = [tuple(map(float, l.split(","))) for l in open(sys.argv[1]) if l.count(",") == 2 and l[0].isdigit() and ",," not in l]
def seen(col):   # mỗi giá trị mới của cột: độ trễ lúc lần đầu nhìn thấy
    out, last = [], rows[0][col]
    for r in rows:
        if r[col] != last: out.append(r[0] - r[col]); last = r[col]
    return sorted(out)
q = lambda v, f: v[int(f * (len(v) - 1))]
a = seen(1); b = sorted(r[0] - r[2] for r in rows)
print(f"thu -> bảng vị trí ({len(a)} lô): p50={q(a,.5):.1f}s p95={q(a,.95):.1f}s max={a[-1]:.1f}s")
print(f"số liệu trên màn hình chậm so với hiện tại ({len(b)} lần đo): p50={q(b,.5):.1f}s p95={q(b,.95):.1f}s max={b[-1]:.1f}s")
P
