# Hạ tầng: WSL2 + k3s (không Docker)

Cụm Kubernetes một node chạy trong WSL2 trên laptop Windows. Mọi dữ liệu nằm trên ổ D.

## Cài trên máy mới bằng một lệnh

```powershell
powershell -ExecutionPolicy Bypass -File infra\setup.ps1
```

- `setup.ps1` (Windows): kiểm tra máy, đặt RAM cho WSL2 nếu chưa có `.wslconfig`, tạo bản Ubuntu riêng tên `BusDelay` và thư mục `bus_data` trên ổ trống nhất, cài bộ thu dữ liệu, gọi `setup.sh`, rồi `bus.ps1 stream on`.
- `setup.sh` (trong WSL): k3s, helm, mật khẩu, image, rồi gọi lần lượt các script ở các mục bên dưới. Chạy lại nhiều lần không sao.
- Báo cáo các năm 2020–2026 lấy sẵn từ dữ liệu mẫu của gói xem thử, không phải tính lại.
- Đừng chuyển thư mục repo sau khi cài: Airflow đọc DAG thẳng từ đó.
- **Airflow trên máy mới:** `bus.ps1 batch on`, mở http://localhost:8080, tự bật các DAG muốn chạy (mặc định tạm dừng). `history_monthly` tải và xử lý dữ liệu từ năm 2020 nên rất nặng (~4,3 GB, khoảng một giờ); nạp xong nó mới chạy được `analysis_weekly`.
- **Gỡ:** `bus.ps1 off`; `wsl --unregister BusDelay` (xóa cả dữ liệu trong cụm); `Unregister-ScheduledTask -TaskName 'BusDelay Collector'`; xóa thư mục `bus_data`.

Đã thử (16/12/2026) `setup.sh` trên Ubuntu 24.04 trống, mạng riêng: cài 7 phút 20 giây (image Docker Hub chép sẵn), chạy lại lần hai không đổi mật khẩu, tính bù + bật stream 2 phút 35 giây, ~360 xe trên bản đồ chậm 67–90 giây, Airflow chạy được 2 DAG, khởi động lại máy vẫn còn dữ liệu. `setup.ps1` mới chạy thử phần kiểm tra và truyền tham số, **chưa chạy trọn trên một máy Windows khác**.

## Dựng lại từ đầu (làm tay từng bước)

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

## Forwarder: đưa dữ liệu thu được vào Kafka

Pod `forwarder` đọc file do bộ thu ghi (`D:\bus_data`, gắn vào pod qua `/mnt/d/bus_data`, chỉ đọc) và gửi vào topic `vehicle_positions`, `trip_updates`. Code ở [../forwarder/](../forwarder/), nạp vào pod qua ConfigMap; thư viện `confluent-kafka==2.16.2` cài lúc pod khởi động (không cần đóng gói image).

```sh
sh forwarder/deploy.sh                  # cập nhật code + khởi động lại pod
```

- Ghi nhớ vị trí đã gửi của từng file (`offsets.json` trên ổ riêng của pod): khởi động lại không gửi lại từ đầu; có thể trùng vài bản tin nếu pod tắt đúng lúc giữa gửi và lưu.
- Lần đầu chạy (ổ trống) gửi toàn bộ dữ liệu đã thu: đó cũng là cách phát lại.
- Bản tin là JSON kèm khai báo cấu trúc: `fetched_at`, `feed_ts`, `event_ts` (ms), `entity_key`, `entity` (bản tin gốc dạng chuỗi JSON). Dòng hỏng gửi sang `dead_letter`.
- Bản TripUpdates đầy đủ mỗi 5 phút (`raw/trip_updates_full`) **chưa gửi** vào Kafka; vẫn nằm ở `D:\bus_data`.

Đã thử (13/12/2026): lần đầu gửi 55.829 bản tin cũ trong ~2 giây; sau đó ~550 bản tin mỗi 20 giây; số gửi khớp số trong Kafka. RAM ~30–50 MiB.

## Kafka Connect: chép Kafka sang MinIO dạng Parquet

Deployment `connect` dùng lại image `apache/kafka:4.3.2` (`connect-distributed.sh`), plugin **Confluent S3 Sink 12.1.16** tải một lần vào ổ `connect-plugins` (kiểm tra SHA-256). Cấu hình connector: [k8s/connect-s3-raw.json](k8s/connect-s3-raw.json).

```sh
kubectl apply -f infra/k8s/kafka-connect.yaml
kubectl -n busdelay rollout status deployment/connect
sh infra/k8s/connect-register.sh        # đăng ký/cập nhật connector s3-raw, in trạng thái
```

- File ra: MinIO `raw/topics/<topic>/date=YYYY-MM-DD/hour=HH/*.snappy.parquet`, chia theo giờ UTC của `fetched_at` (nên dữ liệu phát lại vẫn vào đúng giờ thu).
- Một file mới khi đủ 20.000 bản tin hoặc sau 10 phút; dữ liệu 10 phút gần nhất chưa có trong MinIO.
- Dùng tài khoản gốc MinIO (Secret `minio-root`) cho plugin.
- Nén snappy (thư viện Parquet trong plugin là bản cũ, không dùng zstd).
- Cấu hình connector lưu trong Kafka (`_connect-configs`): khởi động lại pod thì connector tự chạy tiếp.

Đã thử (13/12/2026): đọc lại bằng pyarrow đúng 5 cột + `date`, `hour`; có ~0,2% bản tin trùng do bộ thu khởi động lại (Spark sẽ bỏ trùng); xóa pod `connect` thì connector tự chạy lại.

## Spark 4.3.0 (driver trong pod, Spark tự tạo pod executor)

Image chính thức `spark:4.3.0-scala2.13-java17-python3-ubuntu`. Code ở [../spark/](../spark/), nạp vào pod qua ConfigMap `spark-apps`. Thư viện Kafka, S3 (`hadoop-aws` 3.5.0, kéo theo AWS SDK ~686 MB) và PostgreSQL tải lần đầu rồi lưu ở ổ `spark-ivy`.

```sh
sh spark/deploy.sh                           # ServiceAccount, ổ spark-ivy, ConfigMap code
sh spark/submit.sh gtfs_load.py              # job batch: nạp lịch chạy GTFS mới nhất vào MinIO
sh spark/submit.sh test_delay_logic.py       # test logic tính độ trễ trên cụm
SPARK_EXECUTORS=2 sh spark/submit.sh smoke.py
sh infra/sql/apply.sh                        # tạo bảng TimescaleDB
kubectl apply -f infra/k8s/spark-streaming.yaml   # job streaming (session.ps1 realtime tự bật)
```

- `spark/run.sh` chứa cấu hình chung (Kafka, MinIO, PostgreSQL, RAM). Biến: `SPARK_EXECUTORS`, `SPARK_DRIVER_MEMORY`, `SPARK_EXTRA_CONF`.
- Executor: 1 nhân, heap 1g + 512m ngoài heap (giới hạn pod 1,5 GiB). Driver streaming: heap 1536m, giới hạn pod 2,5 GiB.
- **Lịch chạy** (MinIO `gtfs/published=<thời điểm phát hành>/`): 8 bảng Parquet + ZIP gốc ở `gtfs/zip/`. Bản đang có: `20261211T223039Z` (4.873.375 dòng giờ dừng).
- **Job streaming** (`stream_delay.py`): đọc 2 topic, bỏ trùng, ghép lịch các chuyến xe buýt của hôm qua/hôm nay/ngày mai (~935 nghìn dòng giờ dừng), lô 20 giây, upsert vào `vehicle_position`, `delay_event`, `route_delay_1m`. Tiến độ lưu ở MinIO `checkpoints/stream_delay/`.
- Bảng lịch được **chia sẵn theo khóa ghép và giữ trong bộ nhớ executor**, không broadcast: broadcast bị dựng lại ở mọi lô và từng làm executor hết RAM.
- **Chỉ tính chuyến đang chạy** (từ 14/12): nối bán phần với luồng vị trí xe theo `trip_id` trong khoảng [ts − 90 giây, ts + 30 giây] (`delay_logic.current_trips`). TripUpdates có cả các chuyến sắp chạy đã gán xe; chúng bị loại.
- **Độ trễ thực tế** (từ 14/12, dùng cho MỌI số liệu độ trễ trên dashboard và cảnh báo): bảng `stop_passage`, Spark Streaming tính từ vị trí xe (`delay_logic.stop_passages`): "đang dừng tại trạm k" = đến trạm k; "đang tới trạm k" = đã qua trạm k−1; trạm đầu tính lúc rời bến; mỗi trạm giữ lần quan sát sớm nhất. Độ trễ = lúc qua trạm − giờ theo lịch. Đối chiếu với ước lượng cũ từ dự đoán (53.629 lượt): lệch trung vị 12 giây, 98,8% dưới 1 phút (vị trí 20 giây/lần nên muộn hơn ~11 giây). Dự đoán (`delay_event`) chỉ còn hiện trong khung thông tin của bản đồ (trạm kế tiếp, còn bao lâu). `stop_arrival` (ước lượng từ dự đoán) và `route_delay_1m` vẫn được tính nhưng dashboard không dùng.
  - Trước 14/12 dùng bảng `stop_arrival` trong TimescaleDB (bản dự đoán cuối khi xe còn cách trạm ≤ 60 giây). Kiểm chứng với STOPPED_AT: lệch trung vị 10 giây, 94% lệch dưới 1 phút.
- Đổi logic streaming mà checkpoint cũ không dùng được nữa: xóa `checkpoints/stream_delay` trong MinIO, làm trống bảng rồi chạy lại (Spark đọc lại Kafka từ đầu, Kafka giữ 3 ngày).
- `verify_history_timezone.py`: kiểm chứng giờ trong dữ liệu lịch sử MBTA là giờ Boston (14/12: dịch 0 giờ khớp 71%, các độ dịch khác ≤ 15%).

Đã thử (13/12/2026):
- Job thử: 2 executor đọc được Kafka và Parquet trên MinIO.
- Test logic: ví dụ thật (+340 giây), qua nửa đêm, giờ mùa hè, chỉ có giờ đi, trạm SKIPPED, chuyến hủy, cửa sổ 1 phút đều đúng. Test bắt được lỗi `element_at` trên mảng rỗng (chế độ ANSI của Spark 4), đã sửa.
- Streaming chạy ổn định, dữ liệu trong TimescaleDB chậm ~35 giây so với thực tế. Đối chiếu MBTA V3 API cho 33 chuyến: giờ theo lịch khớp 33/33, giờ dự đoán lệch trung vị 0 giây.
- RAM: driver ~1,5 GB, executor ~1,4 GB; phiên realtime có Spark ~6,7 GB trong WSL2.

## Grafana 13.2.8

Mở **http://localhost:3000** khi đang bật phiên (`session.ps1` tự port-forward), tài khoản `admin`, mật khẩu `GRAFANA_ADMIN_PASSWORD` trong `infra/secrets.local.env`.

```sh
sh infra/sql/grafana_role.sh            # tài khoản database "grafana" chỉ có quyền đọc
py infra/grafana/build_dashboards.py    # (trên Windows) sinh JSON dashboard từ SQL trong script
sh infra/grafana/deploy.sh              # nạp nguồn dữ liệu + dashboard, khởi động lại Grafana
```

- Nguồn dữ liệu TimescaleDB dùng tài khoản `grafana` chỉ đọc (đã thử: đọc được, ghi bị từ chối).
- Dashboard là file trong [grafana/dashboards/](grafana/dashboards/), sinh từ [grafana/build_dashboards.py](grafana/build_dashboards.py). Sửa trên giao diện sẽ mất khi Grafana khởi động lại: muốn giữ thì sửa script.
- **Thời gian thực** (làm lại 14/12 theo "Mô tả chức năng"; tự làm mới 10 giây; giờ Boston; không dùng khung chọn thời gian của Grafana (đã ẩn)):
  - **Bộ lọc** (đầu trang): `Tuyến`, `Mã xe` (danh sách theo tuyến đang chọn), `Trạng thái` — chọn một, nhiều hoặc All. Tuyến có ❗ **Bất thường** khi TB trễ hiện tại cao hơn TB các năm (cùng giờ, cùng loại ngày) trên 15 phút; tuyến bất thường xếp lên đầu danh sách.
  - **Chế độ** (ô `Phát lại từ` và `Tốc độ` đầu trang): `Trực tiếp` = vị trí hiện tại, thống kê từ 0h hôm nay. Chọn một mốc (0h, 4h, 8h… giờ Boston trong 7 ngày qua, chỉ mốc có dữ liệu) = **phát lại**: bản đồ hiện mỗi xe một điểm tại "giờ đang phát", giờ phát tự chạy theo tốc độ 1x/10x/30x/60x; thống kê và so sánh tính từ 0h của ngày đang phát tới giờ đang phát; đuổi kịp hiện tại thì tự thành trực tiếp. Tải lại trang hoặc đổi tốc độ thì phát lại từ đầu mốc (biến ẩn `t_start` ghi lúc bắt đầu phát). Ô "Chế độ xem" cho biết giờ đang phát. Dữ liệu vị trí giữ 4 tuần.
  - **Trạng thái**: Sớm (sớm hơn lịch trên 5 phút), Đúng giờ (±5 phút), Trễ nhẹ (5–10), Trễ nghiêm trọng (trên 10), Không rõ (chuyến không có trong lịch) — tính theo độ trễ THỰC TẾ tại trạm xe vừa qua; xe chưa qua trạm nào của chuyến = Đúng giờ — tô màu điểm; Trễ bất thường (❗ đỏ: trễ trên 10 phút và hơn TB các xe khác cùng tuyến từ 15 phút, liên tục 3 phút) và Đứng yên (❗ vàng) — biểu tượng đặt cạnh điểm; Mất kết nối (điểm trắng ở vị trí cuối) được ưu tiên hơn mọi trạng thái khác.
  - Chú giải màu ở dải chữ ngay trên bản đồ (❗ đỏ = trễ bất thường, ❗ vàng = đứng yên).
  - **Data toàn cục** (ngay dưới bản đồ, theo thời gian; con lăn để phóng to/thu nhỏ, kéo để dời, thanh trượt; giữ khung khi tự làm mới; vạch vàng "đang xem" = giờ bản đồ đang hiện; đoạn không có dữ liệu thì đường bị ngắt): độ trễ các tuyến đang chọn (5 phút, 7 ngày), độ trễ trung bình toàn mạng + % lượt qua trạm trễ trên 5 phút (5 phút, toàn bộ dữ liệu), cấu thành tổng số xe theo 8 trạng thái + số tuyến bất thường (ảnh chụp mỗi 5 phút, toàn bộ dữ liệu). Biểu đồ cấu thành đọc bảng `status_snapshot`: mỗi xe một trạng thái theo ưu tiên Mất kết nối > Trễ bất thường > Đứng yên > mức trễ, cộng lại bằng số xe trên bản đồ; `refresh_alerts` ghi mỗi khi qua mốc 5 phút (stream và luồng tính bù), giữ 4 tuần. Tính lại một khoảng: `SELECT record_status_snapshot(m) FROM generate_series(a, b, interval '5 minutes') m` (319 mốc mất 7 giây). Plugin Business Charts (volkovlabs-echarts-panel 7.3.0, ECharts), `grafana/deploy.sh` tự cài một lần vào ổ dữ liệu của Grafana (cần mạng).
  - **Popup chi tiết xe** (15/12): trỏ vào xe thấy bảng nổi của Grafana; **bấm** vào xe mở popup che ~2/3 bản đồ, 2 thẻ: *Xe buýt* (thông tin lúc này, nút **Ghim**) và *Lịch sử hành trình xe* (từng trạm đã qua trong ngày theo chuyến: tuyến, trạm, lịch, thực tế, trạng thái; ghi chú bến đầu/bến cuối). Số chỉ đổi khi bấm *Cập nhật*; đóng bằng ✕ hoặc bấm ra ngoài. Xe ghim có icon cái ghim trên bản đồ, lọc bằng Trạng thái = *Ghim* (chọn cùng trạng thái khác thì lấy hợp); danh sách ghim nhớ trong trình duyệt đang dùng. Giờ tới bến cuối là ước tính từ tọa độ vì MBTA không báo (0/5.159 chuyến). Mã: [grafana/vehicle_panel.js](grafana/vehicle_panel.js), chạy trong dải chú giải màu (plugin Business Charts), đọc mã xe từ bảng nổi của Grafana 13, nên nâng cấp Grafana thì thử lại (bảng nổi bị xóa trắng mỗi lần bản đồ làm mới, nên mã nhớ xe vừa hiện; 16/12). Hàm SQL `vehicle_journey`, `pins`, `is_pinned`; bảng `trip_terminal` (~14 MB). Chỉ truy vấn lúc bấm: ~0,2 giây.
  - **Mốc "dữ liệu đã đủ"** (15/12): màn hình trực tiếp hiện tại mốc mà mọi luồng ghi đã xử lý xong (bảng `stream_progress`, hàm `data_clock()`), chậm hơn bây giờ ~55–85 giây. Stream vừa bật hoặc đang đuổi kịp thì mốc đứng yên (khung "Chế độ xem" ghi "Đang đuổi kịp"), chưa đánh giá cảnh báo; kịp rồi `advance_ready()` đánh giá bù cảnh báo và ảnh chụp theo từng phút cho cả đoạn, rồi mới công bố mốc mới. Mốc cũ hơn 30 phút (stream tắt) thì bản đồ trống, khung ghi dữ liệu đủ tới lúc nào. Biểu đồ chỉ vẽ khung 5 phút đã đủ. Lượt qua trạm đầu tiên sau khi không thấy xe hơn 2 phút (`first_sight`) không dùng làm số đo vì không rõ xe qua lúc nào (0,4% số lượt).
  - **Một nguồn duy nhất** (15/12): bản đồ, cảnh báo, các bảng thống kê, dấu ❗ ở bộ lọc Tuyến và ảnh chụp 5 phút đều lấy từ `fleet_at(c)` / `open_alerts_at(c)` ([sql/dashboard.sql](sql/dashboard.sql)), nên cùng thời điểm thì cùng số; trực tiếp và phát lại cũng vậy. Xe chưa qua trạm nào của chuyến: chưa có số đo, không tính vào TB, khung thông tin ghi rõ. Kiểm tra chéo với phép tính độc lập từ bảng gốc: `sh infra/sql/check_consistency.sh [số giờ]`, cột "lech" phải bằng 0 (đo 15/12: 37 giờ, 104.454 lượt xe, 7 phép kiểm tra đều lệch 0).
  - **Thống kê độ trễ theo bộ lọc**: mọi bảng trong nhóm theo cả ba bộ lọc. *Theo xe* và *theo tuyến* có cả số **ngay lúc này** (các xe đang hiện trên bản đồ, tại giờ đang xem; theo tuyến kèm số xe có số đo / đang chạy) và số **trong ngày** (cộng dồn từ 0h của ngày đang xem tới giờ đang xem, kể cả khi phát lại); *theo khung giờ*: mọi khung giờ có dữ liệu của cả ngày đang xem, TB = tổng độ trễ mọi lượt qua trạm trong giờ / số lượt; *Cảnh báo đang mở*; *Đối chiếu trễ bất thường* (từng xe của tuyến: độ trễ, có tính vào TB không, so với gì, chênh bao nhiêu, kết luận; xe ngoài bộ lọc vẫn hiện với ghi chú "Chỉ để so"). Mục "Data cục bộ" cũ đã bỏ (15/12), nội dung gộp vào đây.
  - **So sánh** TB hiện tại với TB **năm ngoái** và TB **các năm đã batch** (tổng, theo tuyến, theo khung giờ): mức lịch sử lấy cùng tuyến/loại ngày/giờ với từng bản ghi hiện tại. Không so theo xe vì dữ liệu lịch sử không có mã xe. Cả hai đều là độ trễ thực tế khi xe qua trạm (lịch sử chỉ đo ở các trạm mốc). Ô TB hiện tại / đang lọc / năm ngoái tô xanh nếu thấp hơn TB các năm, đỏ nếu cao hơn (cột ẩn `_s_*` + tuỳ chọn "Styling from field" của bảng Grafana 13).
  - Hàng "Khác" cũ đã bỏ (15/12): các bảng chuyển sang hai nhóm trên; ô số "Lượt qua trạm trễ trên 5 phút" bỏ (đã có trong biểu đồ toàn mạng).
  - **Khung thông tin** khi trỏ chuột vào xe: trạm vừa qua và lúc qua, độ trễ thực tế; thêm trạm sắp tới và giờ dự kiến đến, tính từ thời điểm của vị trí xe đang hiện ("còn X phút", "còn dưới 1 phút", "sắp đến"; bản tin dự đoán mới nhất chỉ nói về trạm xe đã qua thì ghi "chưa có dự đoán mới"). Trạm kế tiếp trong dự đoán = trạm đầu tiên có giờ dự kiến còn sau thời điểm bản tin (MBTA vẫn liệt kê trạm xe đang đỗ) ("còn X phút (HH:MM)") — chỗ duy nhất dùng dự đoán của MBTA.
  - SQL dùng chung ở [sql/dashboard.sql](sql/dashboard.sql): `play_clock`, `view_window`, `map_points`, `map_flags`, `delay_records`, `compare_delay`, `cmp_style`, view `baseline_cell`. Đo (14/12): phát lại ~630 xe, bản đồ 0,1 giây, bảng 0,0–0,3 giây.
- **Báo cáo định kỳ** (dữ liệu lịch sử MBTA 2020–2026): nhóm **Phân tích từng năm** (biến `Năm`: độ trễ TB theo tháng, mỗi tác nhân thời tiết một cột) và **Phân tích xu hướng** (độ trễ TB và tỷ lệ trễ trên 5 phút theo tháng qua các năm, mỗi tác nhân một đường), từ bảng `report_weather_month`. Tác nhân theo giờ: Mưa ≥ 0,5 mm, Tuyết > 0, Nóng ≥ 30°C, Lạnh ≤ −10°C, Gió mạnh ≥ 40 km/h, còn lại Bình thường (một giờ có thể thuộc nhiều tác nhân). Đường xu hướng nối qua tháng thiếu (vd tuyết chỉ có mùa đông). Nhóm **Báo cáo về độ trễ khác**: tỷ lệ trễ theo khung giờ chia theo thời tiết (gộp 2020–2026), theo giờ, theo tháng, 20 tuyến trễ nhất, điểm nghẽn, dồn xe (xe sau tới quá sát xe trước: khoảng cách dưới 1/4 kế hoạch). Cột "90% lượt trễ không quá" = P90.
- Có ổ dữ liệu riêng và tắt tự cài plugin: không có hai điều này, Grafana 13 khởi động rất nặng (từng ăn hơn 3 nhân CPU và hết 512 MiB RAM).

Đã thử (13/12/2026): mở bằng trình duyệt, cả 12 panel có dữ liệu; RAM ~250–310 MiB lúc rảnh.

### Cảnh báo

Hàm SQL `refresh_alerts()` (trong [sql/busdelay_schema.sql](sql/busdelay_schema.sql)) đánh giá lại mọi cảnh báo; Spark Streaming gọi nó sau mỗi lô vị trí xe (~20 giây). Mốc thời gian là **vị trí xe mới nhất**, không phải giờ hệ thống, nên phát lại dữ liệu cũ vẫn ra đúng cảnh báo.

| Loại | Điều kiện |
|---|---|
| Tuyến trễ bất thường | Độ trễ TB hiện tại của tuyến (xe đang chạy, ≥ 3 xe) cao hơn **mức thường lệ** ≥ 15 phút (14/12: trước là 10) — hiện bằng ❗ trong bộ lọc Tuyến |
| Xe trễ bất thường (trạng thái "Trễ bất thường") | Xe trễ **trên 10 phút** và hơn mức so sánh ≥ 15 phút, liên tục ≥ 3 phút. Mức so sánh = TB các xe **khác** cùng tuyến có số đo; dưới 2 xe khác thì so với mức thường lệ và ghi rõ (sửa 15/12) |
| Xe đứng yên | Di chuyển < 50 m trong 10 phút, đang giữa hành trình |
| Mất tín hiệu | Không có vị trí mới > 5 phút, đang giữa hành trình và còn hơn 2 trạm tới bến cuối; quá 60 phút coi như xe đã ngừng chạy |

- **Mức thường lệ** = độ trễ TB của tuyến cùng loại ngày (ngày thường/cuối tuần) và giờ, từ dữ liệu lịch sử MBTA mọi năm đã batch (bảng `report_route_hour`, Spark Batch `history_analysis.py` ghi). Tuyến tần suất cao MBTA đo theo giãn cách nên có giờ không đủ điểm đo theo lịch: khi đó dùng TB cả ngày của tuyến, rồi TB mọi tuyến cùng giờ.
- Mã tuyến lịch sử ("01", "SL1") được đổi sang `route_id` GTFS ("1", "741") để ghép với dữ liệu thời gian thực: khớp 110/114 tuyến đang chạy.
- **Giữa hành trình** = không ở bến đầu và chưa tới bến cuối (bảng `trip_last_stop`, Spark Streaming ghi lúc khởi động). Không loại bến cuối thì xe hết chuyến (ngừng gửi vị trí) bị báo mất tín hiệu: 65 cảnh báo → 2. Từ 14/12 mất tín hiệu còn bỏ qua xe chỉ còn 1–2 trạm tới bến cuối: cuối giờ chạy ban đêm nhiều xe tắt định vị ở đó (đo: 3/8 cảnh báo đêm 14/12 là trường hợp này).
- Vòng đời: mỗi sự việc một dòng trong `alert`; mở khi điều kiện đúng (xe trễ nghiêm trọng cần giữ 3 phút, theo dõi ở `alert_candidate`), đóng khi điều kiện đã hết liên tục 2 phút (`ended_at` = lần cuối còn đúng). Không có khoảng chờ này thì cảnh báo tuyến nhấp nháy quanh ngưỡng (tuyến 108: mở/đóng 4 lần trong 3 phút).
- Dashboard chỉ hiện cảnh báo được cập nhật trong 5 phút, để khi luồng xử lý dừng không còn hiện cảnh báo cũ như đang mở.
- Test (chạy trong transaction rồi ROLLBACK, không để lại dữ liệu): `sh infra/sql/test_alerts.sh`. Thời gian chạy hàm: ~110 ms trên ~65 nghìn vị trí xe trong 70 phút.
- Chỉ hiển thị trên dashboard; chưa gửi thông báo ra ngoài (email, chat).

## Airflow 3.4.1 (Helm chart chính thức 1.22.0, KubernetesExecutor)

```sh
sh infra/airflow/install.sh             # cài/cập nhật (cần helm trong WSL: xem infra/README đầu file)
```

- Metadata trong database `airflow` của TimescaleDB (TimescaleDB đã tăng `max_connections` lên 60). Không Redis, PgBouncer, statsd, triggerer.
- **DAG** là thư mục [../airflow/dags/](../airflow/dags/) trong repo, gắn vào pod qua `/mnt/d` (ổ `airflow-dags`): sửa trên Windows là Airflow thấy ngay.
- Mỗi tác vụ chạy trong một pod riêng; tác vụ Spark tạo pod driver giống `spark/submit.sh` (cần `sh spark/deploy.sh` khi đổi code Spark).
- Tài khoản giao diện: `admin`, mật khẩu `AIRFLOW_ADMIN_PASSWORD` trong `infra/secrets.local.env`. Mở: `wsl -d Ubuntu-24.04 -u root -- kubectl -n busdelay port-forward svc/airflow-api-server 8080:8080`, rồi http://localhost:8080.
- Chỉ bật trong phiên batch (`session.ps1 batch`).

| DAG | Lịch | Việc |
|---|---|---|
| `gtfs_daily` | hằng ngày | nạp phiên bản GTFS mới (`gtfs_load.py`; đã có thì bỏ qua) |
| `weather_hourly` | hằng giờ | thời tiết Boston 2 ngày gần nhất từ Open-Meteo → MinIO `weather/hourly/date=…/` (không lưu giờ chưa tới) |
| `tu_full_daily` | hằng ngày | `mc mirror` bản TripUpdates đầy đủ từ `D:\bus_data` → MinIO `raw/trip_updates_full/` |
| `history_monthly` | hằng tháng | thời tiết lịch sử từ 2020; lịch sử bus MBTA **mọi năm từ 2020** (`history_load.py all`: tự tìm các năm trên ArcGIS, năm mới tự được nạp, năm chưa đổi thì bỏ qua), rồi gọi `analysis_weekly` |
| `analysis_weekly` | hằng tuần | `history_analysis.py` → bảng `report_*` (Grafana: dashboard báo cáo định kỳ) |

Không bật catchup: mỗi lần chạy tự bù phần bị lỡ (thời tiết lấy 2 ngày, chép TripUpdates đồng bộ cả thư mục, GTFS/lịch sử lấy bản mới nhất).

Đã thử (13–14/12): cả 5 DAG chạy thành công và tự chạy theo lịch; nạp lịch sử 2025–2026 (~25,8 triệu điểm đo theo lịch, 23 tháng; Parquet 577 MB + ZIP 720 MB) và thời tiết 709 ngày; 7 bảng `report_*` có dữ liệu, dashboard báo cáo hiển thị đủ 7 panel. Trong lúc job phân tích ghi đè, bảng `report_*` trống vài giây (Grafana có thể hiện "No data" đúng lúc đó).

Đã thử (14/12, nạp thêm 2020–2024): 7 năm, **92,4 triệu điểm đo theo lịch**, 83 tháng (01/2020–11/2026); Parquet 2,0 GiB + ZIP 2,3 GiB; ~5 phút/năm; job phân tích ~20 phút; thời tiết 2.538 ngày. File MBTA không đồng nhất: ZIP 2020 nén Deflate64 (zipfile của Python không đọc được → dùng commons-compress), tên cột khác nhau giữa các file trong cùng năm (→ chuẩn hoá theo từng file), vài dòng dính ký tự BOM (→ bỏ, có đếm: 7 dòng). Airflow (KubernetesExecutor) có lúc mất dấu pod worker và chạy lặp task đã xong: `history_load` lặp thì vô hại (năm đã nạp bỏ qua), nhưng `run_analysis` lặp kích hoạt phân tích 3 lần — lần thừa đang xếp hàng đã đánh dấu failed.

Sự cố đã gặp khi cài (13/12): chart đòi ổ log ReadWriteMany (local-path không có) → dùng ổ `airflow-logs-rwo` tự tạo; job tạo bảng metadata chạy dạng Helm hook chờ lẫn nhau với `helm --wait` → tắt `useHelmHooks`; Helm cần `KUBECONFIG=/etc/rancher/k3s/k3s.yaml`.

## Kiểm thử tải

```sh
sh spark/bench.sh "1 2 3"     # trong phiên test: Kafka producer + Spark với 1, 2, 3 executor
```

`bench_stream.py` chạy đúng logic của job streaming trên toàn bộ dữ liệu trong Kafka, ghi ra sink `noop` để chỉ đo phần xử lý. Job streaming thật được tạm tắt khi đo rồi bật lại.

Kết quả 14/12/2026 (~1,4 triệu bản tin):

| Thử | Thông lượng | RAM |
|---|---|---|
| Kafka producer, 200.000 × 1 KB, acks=all, 3 bản sao | 15.401 bản tin/giây (14,7 MB/s) | – |
| Spark 1 executor | ~10.000 bản tin/giây (138 giây) | driver + executor 3,1 GB |
| Spark 2 executor | ~13.900 bản tin/giây (100 giây, +39%) | 4,5 GB |
| Spark 3 executor | ~13.900 bản tin/giây (101 giây, không tăng) | 5,5 GB |

Bão hòa từ 2 executor: mỗi topic chỉ có 3 partition và 8 nhân CPU dùng chung với Kafka, MinIO, TimescaleDB. Tải thật chỉ ~20–50 bản tin/giây, dư khoảng 200–500 lần.

## Dùng hằng ngày: bật/tắt từng luồng

Hướng dẫn đầy đủ (RAM, điều kiện trước/sau khi bật) nằm trong file "Danh sách cú pháp.docx" của nhóm. Gõ được ở bất kỳ thư mục nào:

```powershell
powershell -ExecutionPolicy Bypass -File "D:\Document_from_C\2026.1\BigData\BigData_BusDelay\infra\bus.ps1" status
# các lệnh khác thay "status" bằng: collector on|off, stream on|off [-Force], catchup, batch on|off [-Force], grafana on|off, off
```

- `stream` (Kafka, Connect, forwarder, Spark Streaming) và `batch` (Airflow) không bật cùng lúc; kho dữ liệu (MinIO, TimescaleDB) tự bật khi có luồng. Tắt luồng cuối cùng thì WSL2 tắt hẳn.
- `batch off` từ chối nếu còn job Spark batch chạy dở (`-Force` để ép).
- **Luồng tính bù** (`catchup`, quyết định 14/12): xử lý phần dữ liệu bộ thu đã ghi trên ổ D trong lúc stream tắt, để phát lại có đủ độ trễ và cảnh báo. Bước 1: `gtfs_load.py sync` nạp các ZIP lịch bộ thu đã giữ (`D:\bus_data\gtfs`, bộ thu lưu mỗi khi MBTA ra bản mới, ~36 MB/bản) mà MinIO chưa có, rồi hỏi MBTA có bản mới không (mất mạng thì cảnh báo vàng và dùng bản đã có). Bước 2: `catchup.py` lấy phần file forwarder chưa gửi Kafka (theo `offsets.json` của forwarder), chia mỗi phần 3 giờ, tính như stream (vị trí, lượt qua trạm + độ trễ thực tế, dự đoán, độ trễ theo tuyến) bằng lịch của đúng những ngày đó, rồi đánh giá cảnh báo theo từng phút; xong mỗi phần thì lưu vị trí, nên dừng giữa chừng thì lần sau làm tiếp. In tiến độ và thời gian còn lại. Chạy xong tự tắt (RAM thêm ~3–4 GB lúc chạy).
- **`stream on` tự chạy tính bù trước** khi mở stream; lỗi thì không mở (`-Force` để vẫn mở). Không có gì để bù thì chỉ mất thời gian kiểm tra lịch (~45 giây). `catchup` từ chối khi stream đang bật (không có gì để bù).
- Đo (15/12): 14 giờ dữ liệu (104 MB nén) tính bù 4 phút 18 giây (~18 giây mỗi giờ dữ liệu, trong đó cảnh báo ~11 giây/giờ); một ngày ~7–8 phút; 3 tuần ~2,5–3 giờ. Cảnh báo do tính bù so với stream chạy trực tiếp cùng khoảng: 3/14/13/42 (tuyến bất thường/mất kết nối/đứng yên/trễ bất thường) so với 4/15/15/39.
- Trước khi tắt hẳn, mọi thành phần được đưa về 0, nên lần bật sau k3s không khởi động lại thứ không cần (bật Grafana từ trạng thái tắt: 99 → 36 giây). Sau mỗi lần đổi, script xoá bộ nhớ đệm trong WSL2 để Windows lấy lại RAM.
- RAM Windows cấp cho WSL2 (đo 14/12): chỉ Grafana ~3,0–3,3 GB; batch + Grafana ~4,2 GB (khi job Spark chạy ~8–10 GB); stream + Grafana ~7–8 GB; bộ thu dữ liệu ~50 MB.

Lệnh cũ theo phiên vẫn dùng được (gọi sang `bus.ps1`), từ thư mục repo:

```powershell
powershell -ExecutionPolicy Bypass -File infra\session.ps1 realtime   # Kafka, Connect, forwarder, Spark Streaming, MinIO, TimescaleDB
powershell -ExecutionPolicy Bypass -File infra\session.ps1 batch      # tắt Kafka/Connect/forwarder/Spark Streaming; bật Airflow, MinIO, TimescaleDB, Grafana
powershell -ExecutionPolicy Bypass -File infra\session.ps1 test       # như realtime (phát lại nhanh làm riêng)
powershell -ExecutionPolicy Bypass -File infra\session.ps1 off        # tắt hẳn WSL2, trả RAM cho Windows
powershell -ExecutionPolicy Bypass -File infra\session.ps1 status     # không làm WSL2 bật lên
```

- Khi bật phiên, script giữ một tiến trình WSL2 chạy ẩn (vòng lặp port-forward Grafana ra `localhost:3000`) để cụm không tự tắt; `off` dừng tiến trình đó và chạy `wsl --shutdown` (tắt mọi bản Linux trong WSL2).
- Phần đặt số pod nằm ở [session.sh](session.sh): thành phần chưa triển khai thì bỏ qua; khi thêm Spark, Airflow, Grafana thì thêm vào danh sách của từng phiên.
- Bộ thu dữ liệu chạy độc lập trên Windows, không bị ảnh hưởng.

Đã thử (14/12/2026, có Airflow): batch → realtime 51 giây (Airflow tắt), realtime → batch 92 giây; phiên batch ~3,1 GB RAM trong WSL2.
Đã thử (13/12/2026): batch (RAM WSL2 ~1,4 GB) → realtime sẵn sàng sau 55 giây, forwarder gửi bù 217.610 bản tin, connector chạy lại; off → Windows lấy lại RAM ngay; off → realtime sẵn sàng sau 35 giây. Phiên realtime: ~3 GB RAM trong WSL2.

WSL2 tự tắt khi không còn cửa sổ hay lệnh nào dùng nó, kéo theo k3s dừng (dữ liệu trong cụm vẫn còn). Trong lúc làm việc với cụm, giữ mở một cửa sổ `wsl -d Ubuntu-24.04`. Khi WSL2 bật lại, mọi pod tự khởi động lại và chạy tiếp (đã thấy 13/12: Kafka, MinIO, TimescaleDB, forwarder, connect đều tự hồi phục; mất vài phút).

```powershell
wsl -d Ubuntu-24.04 -u root -- kubectl get pods -A   # xem cụm
wsl --shutdown                                         # tắt hẳn WSL2, trả RAM cho Windows
```

Gỡ k3s: `wsl -d Ubuntu-24.04 -u root -- /usr/local/bin/k3s-uninstall.sh`.
