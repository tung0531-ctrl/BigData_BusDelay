# Hạ tầng: WSL2 + k3s (không Docker)

Cụm Kubernetes một node chạy trong WSL2 trên laptop Windows. Mọi dữ liệu nằm trên ổ D.

## Dựng lại từ đầu

1. Cài WSL2 (PowerShell **Run as administrator**, rồi khởi động lại máy):
   ```powershell
   wsl --install --no-distribution
   ```
2. Giới hạn RAM và đặt swap trên ổ D: chép [wslconfig](wslconfig) thành `%USERPROFILE%\.wslconfig`.
3. Cài Ubuntu 24.04 lên ổ D:
   ```powershell
   wsl --install Ubuntu-24.04 --location D:\WSL\Ubuntu-24.04 --no-launch --web-download
   ```
4. Cài k3s (tắt Traefik để tiết kiệm RAM; kubeconfig đọc được không cần sudo):
   ```powershell
   wsl -d Ubuntu-24.04 -u root -- bash -lc "curl -sfL https://get.k3s.io -o /tmp/k3s.sh && INSTALL_K3S_EXEC='--disable traefik --write-kubeconfig-mode 644' sh /tmp/k3s.sh"
   ```
5. Kiểm tra:
   ```powershell
   wsl -d Ubuntu-24.04 -u root -- kubectl get nodes
   ```

## Thông số đã đo (13/12/2026)

- Ubuntu 24.04.5, kernel WSL 6.18, k3s v1.37.3, containerd 2.3.7.
- WSL2 thấy 9,7 GB RAM, swap 8 GB (`D:\WSL\swap.vhdx`).
- Cụm đứng yên: ~1,2 GB RAM trong Linux, CPU ~1%; Windows thấy tiến trình `vmmemWSL` ~2,9 GB (gồm bộ nhớ đệm).
- Đã chạy thử: pod có ổ dữ liệu `local-path`, DNS trong cụm, truy cập Internet từ pod.

## Kafka (3 node KRaft, StatefulSet `apache/kafka:4.3.2`)

Manifest ở [k8s/](k8s/), namespace `busdelay`. Chạy trong WSL, từ thư mục repo (`/mnt/d/Document_from_C/2026.1/BigData/BigData_BusDelay`):

```sh
kubectl apply -f infra/k8s/namespace.yaml -f infra/k8s/kafka.yaml
kubectl -n busdelay rollout status statefulset/kafka
sh infra/k8s/kafka-topics.sh        # tạo vehicle_positions, trip_updates, dead_letter
```

- Mỗi node vừa là broker vừa là controller; heap 512 MB, giới hạn pod 1 GiB; ổ dữ liệu riêng (`local-path`).
- Client trong cụm dùng `kafka.busdelay.svc:9092`.
- Topic: 3 partition, 3 bản sao, `min.insync.replicas=2`, nén zstd, giữ 3 ngày.

Đã thử (13/12/2026):
- Quorum 3 voter, bầu được leader.
- Gửi 100 tin, xóa pod `kafka-0` (đang là controller leader), gửi thêm 100 tin trong lúc nó khởi động lại: nhận đủ 200/200; leader chuyển sang node 1; `kafka-0` lên lại và đồng bộ đủ (ISR 0,1,2).
- RAM 3 broker lúc rảnh: ~400–550 MiB mỗi pod, tổng ~1,4 GB.

## MinIO (kho file S3, image Chainguard)

MinIO bản cộng đồng đã ngừng phát hành image từ 10/2025 và không còn được bảo trì, nên dùng image miễn phí của Chainguard (`cgr.dev/chainguard/minio`), ghim theo digest. Image này không có shell.

```sh
sh infra/k8s/secrets.sh                 # tạo Secret minio-root từ infra/secrets.local.env (chỉ có trên máy)
kubectl apply -f infra/k8s/minio.yaml
sh infra/k8s/minio-buckets.sh           # raw, gtfs, history, weather, checkpoints
sh infra/k8s/mc.sh ls m                 # chạy lệnh mc bất kỳ trong cụm (alias m = MinIO)
```

- Trong cụm: S3 API `http://minio.busdelay.svc:9000`.
- Giao diện web từ Windows: chạy `wsl -d Ubuntu-24.04 -u root -- kubectl -n busdelay port-forward svc/minio 9001:9001`, mở http://localhost:9001, đăng nhập bằng tài khoản trong `infra/secrets.local.env`.
- `infra/secrets.local.env` không có trong repo. Máy mới thì tự tạo file với `MINIO_ROOT_USER=...` và `MINIO_ROOT_PASSWORD=...`.

Đã thử (13/12/2026): ghi một file, xóa pod MinIO, đọc lại được sau khi pod lên lại; mở được giao diện web từ Windows. RAM lúc rảnh ~56 MiB.

## TimescaleDB (`timescale/timescaledb:2.32.3-pg17`)

```sh
sh infra/k8s/secrets.sh                 # thêm Secret timescaledb (mật khẩu postgres, busdelay, airflow)
kubectl apply -f infra/k8s/timescaledb.yaml
```

- Trong cụm: `timescaledb.busdelay.svc:5432`. Hai database: `busdelay` (chủ là tài khoản `busdelay`, đã bật extension timescaledb) và `airflow` (chủ là tài khoản `airflow`, metadata của Airflow).
- Lần đầu khởi động, script trong ConfigMap `timescaledb-init` tạo tài khoản và database; các lần sau không chạy lại.
- Giới hạn pod 1 GiB; `timescaledb-tune` tự đặt `shared_buffers=256MB`, `max_connections=25`.
- Bảng, hypertable và chính sách giữ dữ liệu (chi tiết 4 tuần) tạo cùng job Spark.

Đã thử (13/12/2026): đăng nhập bằng mật khẩu cả hai tài khoản; ghi 1.000 dòng vào hypertable, xóa pod, đọc lại đủ 1.000 dòng. RAM lúc rảnh ~38 MiB.

## Dùng hằng ngày

WSL2 tự tắt khi không còn cửa sổ hay lệnh nào dùng nó, kéo theo k3s dừng (dữ liệu trong cụm vẫn còn). Trong lúc làm việc với cụm, giữ mở một cửa sổ `wsl -d Ubuntu-24.04`.

```powershell
wsl -d Ubuntu-24.04 -u root -- kubectl get pods -A   # xem cụm
wsl --shutdown                                         # tắt hẳn WSL2, trả RAM cho Windows
```

Gỡ k3s: `wsl -d Ubuntu-24.04 -u root -- /usr/local/bin/k3s-uninstall.sh`.
