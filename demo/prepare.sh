#!/bin/sh
# Chạy trong container "prepare": đưa dữ liệu mẫu vào /files và sinh mật khẩu (chỉ lần đầu).
set -e
. /demo/sample.env
F=/files/$SAMPLE_FILE
ok() { echo "$SAMPLE_SHA256  $1" | sha256sum -c >/dev/null 2>&1; }

if ! ok "$F"; then
  if [ -f "/demo/data/$SAMPLE_FILE" ]; then
    cp "/demo/data/$SAMPLE_FILE" "$F.tmp"
  else
    echo "Đang tải dữ liệu mẫu (~55 MB): $SAMPLE_URL"
    wget -O "$F.tmp" "$SAMPLE_URL" || { echo "Không tải được. Tải tay file đó vào thư mục demo/data rồi chạy lại."; exit 1; }
  fi
  ok "$F.tmp" || { echo "File dữ liệu mẫu hỏng hoặc sai phiên bản (SHA-256 không khớp)."; exit 1; }
  mv "$F.tmp" "$F"
fi

for p in postgres_password grafana_db_password grafana_admin_password; do
  [ -s "/files/$p" ] || head -c 18 /dev/urandom | base64 | tr '+/' '-_' > "/files/$p"
done
chmod 444 /files/*_password "$F"   # Postgres và Grafana chạy bằng user khác nhau; ổ này chỉ gắn vào 3 container của gói
echo "Dữ liệu mẫu và mật khẩu đã sẵn sàng."
