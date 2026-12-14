#!/bin/sh
# Lệnh cũ, giữ để tương thích (trong WSL, từ thư mục repo): sh infra/session.sh realtime|test|batch|status
# realtime/test = stream + grafana; batch = batch + grafana. Bật/tắt từng luồng riêng: infra/bus.sh (Windows: infra\bus.ps1).
case "$1" in
  realtime|test) sh infra/bus.sh apply 1 0 1 && echo "Phiên $1 đã sẵn sàng." ;;
  batch) sh infra/bus.sh apply 0 1 1 && echo "Phiên batch đã sẵn sàng." ;;
  status) sh infra/bus.sh status ;;
  *) echo "Dùng: sh infra/session.sh realtime|test|batch|status"; exit 1 ;;
esac
