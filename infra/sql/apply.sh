#!/bin/sh
# Tạo/cập nhật bảng trong database busdelay. Chạy trong WSL, từ thư mục repo: sh infra/sql/apply.sh
set -e
kubectl -n busdelay exec -i timescaledb-0 -- sh -c 'PGPASSWORD="$BUSDELAY_DB_PASSWORD" psql -h 127.0.0.1 -U busdelay -d busdelay -v ON_ERROR_STOP=1 -q' \
  < infra/sql/busdelay_schema.sql
kubectl -n busdelay exec timescaledb-0 -- sh -c 'PGPASSWORD="$BUSDELAY_DB_PASSWORD" psql -h 127.0.0.1 -U busdelay -d busdelay -c "\dt+" -c "\dm"'
