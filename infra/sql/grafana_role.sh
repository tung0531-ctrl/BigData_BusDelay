#!/bin/sh
# Tạo (hoặc đổi mật khẩu) tài khoản grafana chỉ có quyền đọc database busdelay. Chạy lại nhiều lần không sao.
# Chạy trong WSL, từ thư mục repo: sh infra/sql/grafana_role.sh   (mật khẩu lấy từ infra/secrets.local.env)
set -e
PW=$(tr -d '\r' < infra/secrets.local.env | sed -n 's/^GRAFANA_DB_PASSWORD=//p')
[ -n "$PW" ] || { echo "Thiếu GRAFANA_DB_PASSWORD trong infra/secrets.local.env"; exit 1; }
kubectl -n busdelay exec -i timescaledb-0 -- sh -c 'PGPASSWORD="$POSTGRES_PASSWORD" psql -h 127.0.0.1 -U postgres -d busdelay -v ON_ERROR_STOP=1 -q' <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana') THEN CREATE ROLE grafana LOGIN; END IF;
END \$\$;
ALTER ROLE grafana PASSWORD '$PW';
GRANT CONNECT ON DATABASE busdelay TO grafana;
GRANT USAGE ON SCHEMA public TO grafana;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana;
ALTER DEFAULT PRIVILEGES FOR ROLE busdelay IN SCHEMA public GRANT SELECT ON TABLES TO grafana;
SQL
echo "Tài khoản grafana (chỉ đọc) đã sẵn sàng."
