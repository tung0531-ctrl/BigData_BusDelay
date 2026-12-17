# Kiểm thử tải, chịu lỗi, đối chiếu dữ liệu

Chạy trong WSL từ thư mục repo (trừ `lab.ps1`). Mọi phép thử tải dùng **bản sao của job thật** (`patch_jobs.py` đổi topic, checkpoint và ghi vào database `loadtest`), không đụng dữ liệu thật. Kết quả đo ngày 17/12/2026 ở `docs/HIEU_SUAT.md`.

| Lệnh | Việc | Cần bật |
|---|---|---|
| `sh tests/load.sh <tên> <executor> <bản tin/lô/topic> "<bậc tải>" [giây]` rồi `python3 tests/load_report.py <OUT>/<tên>` | Thử tải luồng stream, có ghi database: p50, p95, lag, RAM | Kafka, MinIO, TimescaleDB; stream tắt |
| `sh tests/fault.sh executor\|driver\|forwarder\|connect\|minio\|timescaledb\|db_off\|kafka1\|kafka2` | Làm hỏng một thành phần, đo thời gian phục hồi | stream |
| `sh tests/latency.sh [giây]` | Độ trễ đầu cuối của luồng thật | stream |
| `sh tests/dash.sh [epoch] ["1 2 4 8 16"]` | Nhiều người xem dashboard cùng lúc (pgbench) | TimescaleDB |
| `sh tests/batch.sh ["1 2 4"] ["2026-2026 2020-2026"]` | Spark Batch với số executor và cỡ dữ liệu khác nhau | MinIO, TimescaleDB; stream tắt |
| `reconcile.py` (cách chạy ở đầu file) | Đếm bản tin file gốc → Kafka → MinIO → database | stream |

Xóa database thử khi xong: `kubectl -n busdelay exec timescaledb-0 -- sh -c 'PGPASSWORD=$POSTGRES_PASSWORD psql -h 127.0.0.1 -U postgres -c "drop database loadtest"'`

## Cụm 3 máy ảo (thử mất cả máy)

3 máy VirtualBox Ubuntu 24.04 (`busdelay-n1/n2/n3`, 192.168.56.11–13), k3s 1 server + 2 agent, mỗi máy một broker Kafka. Tắt WSL2 trước khi bật (RAM).

```powershell
powershell -ExecutionPolicy Bypass -File tests\lab.ps1 on      # hoặc off, status
```

Trên n1: `kubectl apply -f tests/lab_kafka.yaml`; `NODE=n1 sh tests/observer_pod.sh vm1 --topic ft_vm1 --seconds 420 --rate 50`; trong lúc đó ngắt nguồn một máy từ Windows: `VBoxManage controlvm busdelay-n3 poweroff`, rồi `VBoxManage startvm busdelay-n3 --type headless`. Kết quả ở dòng `KETQUA` của `kubectl -n busdelay logs vm1`. Spark: gắn nhãn `kubectl label node n2 n3 lab=worker` rồi `sh tests/lab_spark.sh sp2 2`.
