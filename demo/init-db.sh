#!/bin/bash
# Postgres tự chạy file này một lần, khi ổ dữ liệu còn trống: tạo bảng, nạp dữ liệu mẫu, tạo tài khoản chỉ đọc cho Grafana.
set -eo pipefail
run() { psql -v ON_ERROR_STOP=1 -q -o /dev/null -U postgres -d busdelay "$@"; }
run -f /sql/busdelay_schema.sql
run -f /sql/dashboard.sql
# chính sách xóa dữ liệu quá 4 tuần tính theo giờ thật: để lại thì dữ liệu mẫu sẽ bị xóa
run -c "select delete_job(job_id) from timescaledb_information.jobs where job_id >= 1000"
echo "Đang nạp dữ liệu mẫu..."
gunzip -c /files/busdelay_sample_*.sql.gz | run
run -v "grafana_pw=$(cat /files/grafana_db_password)" -f /sql/demo.sql
echo "Đã nạp xong dữ liệu mẫu."
