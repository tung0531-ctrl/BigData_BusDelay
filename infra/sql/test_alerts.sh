#!/bin/sh
# Chạy test của hàm cảnh báo (không để lại dữ liệu). Chạy trong WSL, từ thư mục repo: sh infra/sql/test_alerts.sh
kubectl -n busdelay exec -i timescaledb-0 -- sh -c 'PGPASSWORD="$BUSDELAY_DB_PASSWORD" psql -h 127.0.0.1 -U busdelay -d busdelay -v ON_ERROR_STOP=1 -q' \
  < infra/sql/test_alerts.sql
