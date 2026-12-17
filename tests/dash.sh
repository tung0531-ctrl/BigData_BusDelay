#!/bin/sh
# Nhiều người xem dashboard cùng lúc: mỗi giao dịch pgbench = một lượt làm mới toàn bộ dashboard thời gian thực (mọi truy vấn), tại một mốc xem lại.
# Dùng (WSL, thư mục repo): sh tests/dash.sh [epoch mốc xem] ["<số người...>"] [giây mỗi mức]
set -e
AT=${1:-1797422400} N=${2:-1 2 4 8 16} S=${3:-60}; P=timescaledb-0
python3 tests/dash_queries.py "$AT" /tmp/dash.sql
kubectl -n busdelay exec -i $P -- sh -c 'cat > /tmp/dash.sql' < /tmp/dash.sql
for c in $N; do
  kubectl -n busdelay exec $P -- sh -c "cd /tmp && rm -f pgl.*; PGPASSWORD=\$BUSDELAY_DB_PASSWORD pgbench -h 127.0.0.1 -U busdelay -n -f dash.sql -c $c -j $c -T $S -l --log-prefix=pgl busdelay 2>&1 | grep -E 'tps|failed|actually'; \
    cat pgl.* | awk '{print \$3/1000}' | sort -n | awk -v c=$c '{a[NR]=\$1} END {printf \"NGUOI %d luot=%d p50=%.0fms p95=%.0fms max=%.0fms\\n\", c, NR, a[int((NR+1)*.5)], a[int(NR*.95+.5)], a[NR]}'"
done
