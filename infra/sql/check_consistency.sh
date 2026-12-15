#!/bin/sh
# Kiểm tra chéo số liệu dashboard với phép tính độc lập từ bảng gốc (chỉ đọc). Cần TimescaleDB đang chạy (bật Grafana là đủ).
# Chạy trong WSL, từ thư mục repo: sh infra/sql/check_consistency.sh [số giờ, mặc định 24]. Cột "lech" phải bằng 0 ở mọi dòng.
kubectl -n busdelay exec -i timescaledb-0 -- sh -c 'PGPASSWORD="$BUSDELAY_DB_PASSWORD" psql -h 127.0.0.1 -U busdelay -d busdelay -v ON_ERROR_STOP=1 -v hours='"${1:-24}" \
  < infra/sql/check_consistency.sql
