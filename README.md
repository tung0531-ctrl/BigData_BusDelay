# BigData_BusDelay

Hệ thống theo dõi độ trễ xe buýt MBTA (Boston) theo thời gian thực và phân tích lịch sử. Đồ án môn Lưu trữ và xử lý dữ liệu lớn, Nhóm 15.

Kiến trúc: bộ thu dữ liệu → Kafka (3 node KRaft) → Spark Structured Streaming → TimescaleDB → Grafana; Kafka Connect → MinIO; Airflow + Spark Batch cho phân tích lịch sử; chạy trên k3s trong WSL2 (không cần Docker; Docker chỉ dùng cho gói xem thử).

## Xem thử nhanh (chỉ cần Docker)

Xem dashboard với dữ liệu mẫu 13–14/12/2026, không cần dựng cả hệ thống: vào thư mục `demo`, chạy `docker compose up -d`, mở http://localhost:3000. Chi tiết: [demo/README.md](demo/README.md).

## Cài bản đầy đủ (xem xe chạy trực tiếp)

Cần Windows 10/11, 16 GB RAM, 40 GB ổ đĩa trống, WSL2 và Python. Tải repo về, mở PowerShell trong thư mục repo, chạy:

```powershell
powershell -ExecutionPolicy Bypass -File infra\setup.ps1
```

Lệnh này kiểm tra máy (thiếu gì thì báo cách cài), tự dựng mọi thứ, sinh mật khẩu riêng, rồi bật xem trực tiếp ở http://localhost:3000. Lỗi giữa chừng thì chạy lại đúng lệnh đó. Chi tiết, cách tắt và gỡ: [infra/README.md](infra/README.md#cài-trên-máy-mới-bằng-một-lệnh).

## Trạng thái

| Phần | Trạng thái |
|---|---|
| Bộ thu dữ liệu (`collector/`) | Xong, đang chạy |
| Cụm k3s trong WSL2 (`infra/`) | Xong, đang chạy |
| Kafka 3 node KRaft (`infra/k8s/`) | Xong, đã thử chịu lỗi |
| MinIO (`infra/k8s/`) | Xong, đã thử lưu bền |
| TimescaleDB (`infra/k8s/`) | Xong, đã thử lưu bền |
| Forwarder: dữ liệu thu → Kafka (`forwarder/`) | Xong, đang chạy |
| Kafka Connect: Kafka → MinIO Parquet (`infra/k8s/`) | Xong, đang chạy |
| Lịch chạy GTFS → MinIO, bảng TimescaleDB (`spark/`, `infra/sql/`) | Xong |
| Spark Streaming tính độ trễ → TimescaleDB (`spark/`) | Xong, đang chạy |
| Luồng tính bù: dữ liệu thu lúc stream tắt, lịch đúng từng ngày, chạy trước mỗi lần bật stream (`spark/jobs/catchup.py`, `infra/bus.ps1 catchup`) | Xong |
| Grafana: dashboard thời gian thực (bộ lọc tuyến/xe/trạng thái, phát lại từ một mốc với tốc độ chọn được, thống kê, so sánh với các năm) và báo cáo lịch sử (từng năm, xu hướng theo thời tiết) (`infra/grafana/`, `infra/sql/dashboard.sql`) | Xong |
| Airflow (5 DAG), Spark Batch phân tích lịch sử MBTA 2020–2026, tự nhận năm mới (`airflow/`, `spark/`) | Xong |
| Cảnh báo: tuyến bất thường (❗ trong bộ lọc), xe trễ bất thường, đứng yên, mất kết nối (`infra/sql/`, dashboard thời gian thực) | Xong, đang chạy |

## Tài liệu

- [docs/bao_cao_bus_delay_v2.docx](docs/bao_cao_bus_delay_v2.docx): báo cáo thiết kế hệ thống (v2).
- [infra/README.md](infra/README.md): dựng lại toàn bộ hạ tầng, cách dùng từng thành phần, số liệu đã thử.
- [docs/HIEU_SUAT.md](docs/HIEU_SUAT.md): hiệu suất hạ tầng và nhật ký các lần tối ưu (số đo trước/sau).

## Mật khẩu

Mọi mật khẩu nằm trong `infra/secrets.local.env`, file này **không có trong repo** (đã chặn bằng `.gitignore`). Máy mới: `infra/setup.ps1` tự sinh file này. Dựng tay thì tạo file với các khóa: `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `POSTGRES_PASSWORD`, `BUSDELAY_DB_PASSWORD`, `AIRFLOW_DB_PASSWORD`, `GRAFANA_ADMIN_PASSWORD`, `GRAFANA_DB_PASSWORD`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_FERNET_KEY` (32 byte, base64 urlsafe), `AIRFLOW_API_SECRET`, `AIRFLOW_JWT_SECRET`; rồi chạy `sh infra/k8s/secrets.sh`.

## Bộ thu dữ liệu

Khoảng 20 giây một lần, tải [VehiclePositions](https://cdn.mbta.com/realtime/VehiclePositions.json) và [TripUpdates](https://cdn.mbta.com/realtime/TripUpdates.json):

- Chỉ giữ xe buýt (route_type = 3 trong GTFS Static; danh sách tuyến tự cập nhật khi MBTA đổi bản).
- Bỏ bản tin trùng theo mã xe/mã chuyến + timestamp.
- TripUpdates chỉ giữ đến trạm thứ 3 còn giờ dự đoán (trạm SKIPPED xen giữa vẫn giữ). Cứ 5 phút lưu thêm một bản đầy đủ.
- Lỗi mạng thì ghi log và thử lại, không dừng: mạng treo quá 15 giây thì bỏ lượt đó; hai feed tải độc lập; chỉ nghỉ lâu khi cả hai feed lỗi liên tiếp từ 3 lượt. Ổ còn dưới 5 GB thì tạm ngừng ghi.
- ETag của GTFS lưu ở `bus_routes.json.etag.json`, nên khởi động lại không tải lại file ~37 MB (tải lại giành băng thông với feed chính).

Bật/tắt cụm theo phiên: xem [infra/README.md](infra/README.md#dùng-hằng-ngày-bậttắt-theo-phiên).

Dữ liệu ghi theo giờ UTC, mỗi dòng là `{"fetched_at", "feed_ts", "entity"}` với `entity` giữ nguyên bản tin gốc:

```
D:\bus_data\
  raw\vehicle_positions\YYYY-MM-DD\HH.jsonl.gz
  raw\trip_updates\YYYY-MM-DD\HH.jsonl.gz
  raw\trip_updates_full\YYYY-MM-DD\HH.jsonl.gz
  bus_routes.json   status.json   logs\collector.log
```

Đọc lại một file (bỏ qua khối cuối nếu máy tắt giữa lúc ghi): `collector.read_records(path)`.

Lần chạy đầu tiên trên máy mới, khi chưa có `bus_routes.json`, vài phút đầu ghi mọi phương tiện (cả tàu điện) cho đến khi tải xong GTFS. Bước xử lý sau vẫn lọc theo tuyến nên không ảnh hưởng kết quả.

### Chạy

```powershell
# chạy nền mỗi khi đăng nhập Windows (Task Scheduler)
powershell -ExecutionPolicy Bypass -File collector\install_task.ps1
# gỡ
Unregister-ScheduledTask -TaskName 'BusDelay Collector' -Confirm:$false
# chạy tay để thử
py collector\collector.py --root D:\bus_data
# test
cd collector; py -m unittest test_collector
```

Máy ngủ hoặc tắt thì không thu được dữ liệu giai đoạn đó.
