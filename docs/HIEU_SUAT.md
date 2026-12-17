# Hiệu suất hạ tầng và nhật ký tối ưu

Ghi ngắn các lần tối ưu đáng kể, kèm số đo trước/sau, để dùng cho báo cáo dự án. Máy chạy: laptop 8 nhân / 16 GB RAM, cụm k3s một node trong WSL2 (trần 10 GB RAM). **Có thay đổi lớn về hiệu suất thì thêm một dòng vào mục 2.**

## 1. Số liệu nền (đo 13–14/12/2026, bổ sung 17/12)

| Thành phần | Số đo |
|---|---|
| Dữ liệu vào | ~800 xe/ngày; ngày đủ 24 giờ (16/12): 5,6 triệu bản tin, 0,3 GB (gzip); trung bình 57, giờ cao nhất 98, phút cao nhất 129 bản tin/giây |
| Kafka 3 node (KRaft) | 15.401 bản tin/giây (1 KB, acks=all, 3 bản sao); RAM ~1,3–1,4 GB tổng; tắt node leader khi đang gửi: nhận đủ 200/200 |
| Spark Streaming (1 executor) | dữ liệu trong TimescaleDB chậm ~35 giây so với thực tế; xử lý dồn tồn ~30 lần thời gian thực (8 giờ dữ liệu trong 16,5 phút) |
| Spark, thông lượng tối đa (`spark/bench.sh`) | 1 executor ~10.000 bản tin/giây; 2 executor ~13.900 (+39%); 3 executor ~13.900 (bão hòa: 3 partition/topic, 8 nhân dùng chung) |
| Stream có ghi database (17/12, `tests/load.sh`) | cấu hình đang chạy (1 executor, trần 20.000/lô/topic) theo kịp 1.500 bản tin/giây, p95 31,8 giây; bỏ trần: 1 executor 2.000, 2 executor 8.000 bản tin/giây (p95 34,8 giây) |
| Độ trễ đầu cuối (17/12) | tải về → bảng vị trí: p50 26,4, p95 28,0 giây; màn hình chậm p50 68,6, p95 92,0 giây |
| Chịu lỗi (17/12, `tests/fault.sh`) | 9 ca trên cụm chính: tự phục hồi sau 52–201 giây, 33.038 vị trí + 99.586 dự đoán khớp từ file tới database, mất 0, trùng 0; ngắt điện 1/3 và 2/3 máy ảo: Kafka mất 0 bản tin, ngừng ghi 8 và 206 giây |
| Dashboard nhiều người xem (17/12, `tests/dash.sh`) | 21 truy vấn/lượt: 1 kết nối 1,77 giây, 16 kết nối 4,64 giây (p95 6,06); ~30 người xem; chậm nhất là biểu đồ 7 ngày theo tuyến 1,18 giây |
| Spark Batch, phân tích lịch sử (17/12, `tests/batch.sh`) | 1/2/4 executor: 1 năm 316/218/187 giây; 3 năm 928/485/360; 7 năm (92,4 triệu điểm đo) 1.986/1.234/825 giây |
| RAM theo phiên (WSL2) | realtime ~6,7 GB; batch ~3,1 GB lúc rảnh (+2,5–4 GB khi chạy job Spark); off: trả hết cho Windows |
| Bật phiên | realtime 35–55 giây; batch ~90 giây |
| Độ chính xác | giờ theo lịch khớp MBTA V3 API 33/33 chuyến; độ trễ thực tế ước lượng lệch trung vị 10 giây so với lúc xe báo dừng tại trạm |

## 2. Nhật ký tối ưu

| Ngày | Thành phần | Vấn đề | Thay đổi | Trước → Sau |
|---|---|---|---|---|
| 13/12 | Bộ thu dữ liệu | Lưu TripUpdates đầy đủ quá nặng | Chỉ giữ 3 trạm kế tiếp mỗi lượt; bản đầy đủ chỉ 5 phút/lần | ~0,7 GB → ~0,12 GB/ngày cho TripUpdates (giảm ~6 lần) |
| 13/12 | Bộ thu dữ liệu | Mạng chập chờn: 28 lần treo/3 giờ, mỗi lần mất ~100 giây | Bỏ lượt treo sau 15 giây (trước 60), hai feed tải độc lập, chỉ nghỉ khi lỗi liên tiếp; lưu ETag để không tải lại GTFS 37 MB mỗi lần khởi động | 452/~540 lượt (mất ~16%) → 965/965 lượt, 0 lỗi |
| 13/12 | Kafka | Cân nhắc giảm còn 2 node để tiết kiệm RAM | Giữ 3 node: 2 node thì mất 1 node là cụm dừng | Tiết kiệm được chỉ ~0,3–0,6 GB, không đáng đổi lấy khả năng chịu lỗi |
| 13/12 | Lưu trữ | CSV chiếm nhiều chỗ, đọc chậm | Chuyển sang Parquet (nén snappy) | Lịch GTFS: 228 MB → 36 MB; lịch sử bus 2025–2026: ~6 GB CSV → 577 MB |
| 13/12 | Phiên làm việc | Tắt phiên nhưng máy ảo WSL2 vẫn giữ ~3 GB RAM | `wsl --shutdown` thay cho `--terminate` | Còn 3 GB → trả hết ngay |
| 13/12 | Spark: nạp GTFS | Driver hết RAM khi đọc file 230 MB vào bộ nhớ | Đi qua đĩa tạm, Hadoop đọc dần từ đĩa lên MinIO | OOMKilled → chạy xong trong 1,5 GiB |
| 13/12 | Spark Streaming | Broadcast bảng lịch ~1 triệu dòng bị dựng lại ở mọi lô | Chia sẵn bảng lịch theo khóa ghép, giữ trong bộ nhớ executor, tắt broadcast | Executor hết RAM, bị thay 3 lần/3 phút, driver 2,4 GB → không khởi động lại, driver ~1,5 GB |
| 13/12 | Grafana 13 | Khởi động ăn >3 nhân CPU, hết 512 MiB, không phản hồi | Ổ dữ liệu riêng (không chạy lại bước chuyển đổi database), tắt tự tải plugin, giới hạn 1 GiB | >3 nhân → ~0,01 nhân lúc rảnh; ~250–310 MiB |
| 14/12 | Spark Streaming | Tính cả chuyến sắp chạy, số liệu lệch với dashboard | Nối bán phần với luồng vị trí xe theo `trip_id` | `delay_event` bớt ~16% dòng thừa; mọi số liệu cùng một cách tính |
| 14/12 | TimescaleDB | Chỉ có độ trễ dự đoán | Thêm `stop_arrival` (continuous aggregate): độ trễ thực tế ước lượng | Dự đoán 25,7% trễ > 5 phút, thực tế 30,4%: dự đoán của MBTA hơi lạc quan |
| 14/12 | Spark Batch | Spark tự broadcast bảng lớn, driver hết RAM | Tắt broadcast tự động trong job nặng; `submit.sh` chỉnh được RAM driver | OOMKilled → chạy xong |
| 14/12 | Cảnh báo | Cảnh báo mất tín hiệu báo cả xe đã hết chuyến; cảnh báo tuyến nhấp nháy quanh ngưỡng | Loại xe đã tới bến cuối (`trip_last_stop` từ GTFS); chỉ đóng cảnh báo khi điều kiện hết liên tục 2 phút | Mất tín hiệu: 65 → 2 cảnh báo; tuyến 108: 4 lần mở/đóng trong 3 phút → 1 sự việc. Hàm đánh giá ~110 ms/lô 20 giây |
| 14/12 | Spark Batch: lịch sử | Mỗi năm phải ghi tay mã item ArcGIS; file 2020 nén Deflate64 và đổi tên cột ngay trong năm (`service_date`/`ServiceDate`, `Route`, `Stop`…), có dòng dính ký tự BOM | Tự tìm năm trên ArcGIS; giải nén bằng commons-compress; đọc từng file, chuẩn hoá tên cột; ngày lỗi thì bỏ và đếm | 2 năm → 7 năm (2020–2026): 92,4 triệu điểm đo theo lịch, Parquet 2,0 GiB + ZIP 2,3 GiB; ~5 phút/năm; bỏ 7 dòng hỏng / ~190 triệu dòng; phân tích ~20 phút |
| 14/12 | Grafana: xem lại hành trình | Lấy mọi vị trí của mọi xe trong khoảng: 1 giờ = 55 nghìn điểm, 3,7 giây, trình duyệt vẽ chậm | Lấy mẫu đều tối đa ~60 điểm/xe (≥ 30 giây/điểm); biểu tượng ❗ lấy thẳng từ bảng `alert` | 55 nghìn → 20 nghìn điểm; 3,7 → 0,3 giây (1 giờ), 1,3 giây (4 giờ) |
| 14/12 | Bật/tắt luồng | Chỉ chuyển được cả phiên; bật lại từ trạng thái tắt thì k3s khởi động lại cả Kafka, Spark của lần trước; WSL2 giữ bộ nhớ đệm lâu | Script `bus.ps1` bật/tắt từng luồng; đưa mọi thành phần về 0 trước khi tắt hẳn; xoá bộ nhớ đệm sau mỗi lần đổi | Bật Grafana từ trạng thái tắt: 99 → 36 giây; RAM Windows khi chỉ bật Grafana: 4,6 → 3,0–3,3 GB; tắt hết: 0 |
| 15/12 | Luồng tính bù (catchup) | Bật lại stream thì Spark Streaming tự xử lý dữ liệu tồn: lịch chỉ 3 ngày (cũ hơn thì mất độ trễ), cảnh báo đánh giá theo lô lớn nên sót (đoạn 15–17h UTC 14/12) | Job riêng chạy trước khi mở stream, mỗi phần 3 giờ, lịch đúng từng ngày, cảnh báo từng phút; pod 4 GiB (phần 6 giờ ban ngày làm pod 3 GiB hết RAM) | 14 giờ dữ liệu: 4 phút 18 giây (~18 giây/giờ dữ liệu); cảnh báo khớp stream trực tiếp (39–43 so với 42 trễ bất thường) |
| 15/12 | Bộ nhớ khi chạy lâu (Spark, Grafana) | Spark driver bị tắt vì hết bộ nhớ sau ~25 phút (nhớ 1.000 truy vấn cho trang theo dõi); executor chạm trần 1,5 GB, bị thay 2 lần/35 phút; Grafana chạm trần 1 GB thì đơ | Chỉ giữ 10 truy vấn; heap driver 1.536 → 1.280 MB, `MALLOC_ARENA_MAX=2`; executor thêm 384 MB ngoài heap; Grafana trần 1,5 GB, `GOMEMLIMIT` 1.000 MiB, tối đa 4 CPU | 35 phút không khởi động lại: driver 1,4–1,8 GB (trần 2,5), executor ~1,65 GB (trần 1,9); Grafana 344–390 MB khi tải như 2 người xem trong 8 phút, trung vị 0,4 giây/lượt |
| 15/12 | Grafana: cấu thành tổng số xe | Chưa có; tính trực tiếp từ vị trí xe thì mỗi mốc ~22 mili giây, 4 tuần (~8.000 mốc) ước ~3 phút cho mỗi lần làm mới | Ghi sẵn ảnh chụp mỗi 5 phút vào bảng `status_snapshot` (lúc đánh giá cảnh báo), biểu đồ chỉ đọc bảng này | Tính bù 319 mốc: 7,1 giây (một lần); truy vấn biểu đồ: dưới 0,1 giây |
| 15/12 | Stream lúc khởi động / đuổi kịp | Màn hình tính trên dữ liệu mới có một phần: Spark dừng 4 phút thì số xe rơi 174 → 0, xe im lặng vọt 71 → 240 | Chỉ hiện tới mốc mọi luồng đã xử lý đủ; kịp rồi đánh giá bù từng phút | Số xe giữ nguyên 174 rồi chuyển thẳng sang 162, biểu đồ không thủng mốc; đuổi kịp sau ~70–120 giây; bình thường chậm 55–85 giây; kiểm tra chéo lệch 0 |
| 15/12 | Cảnh báo: một nguồn tính (`fleet_at`) | Đánh giá cảnh báo ~11 giây cho mỗi giờ dữ liệu; mỗi bảng tự tính riêng, số liệu lệch nhau | Dồn vào một hàm, tính một lần cho mỗi thời điểm | ~4,4 giây cho mỗi giờ dữ liệu (37 giờ: 162 giây, gồm cả ảnh chụp); các bảng 0,05–0,2 giây |
| 14/12 | Grafana: phát lại từ một mốc | Xem lại = vệt đường mọi xe trong khoảng: 1 giờ ~20 nghìn điểm, 0,3–1,5 giây | Ảnh chụp tại giờ đang phát: mỗi xe một điểm; tự làm mới 30 → 10 giây để giờ phát chạy mượt | ~20 nghìn → ~630 điểm; bản đồ 0,3–1,5 → 0,1 giây; mọi panel ≤ 0,3 giây (so sánh trực tiếp cả ngày 0,6–0,7 giây) |
| 14/12 | Độ trễ realtime | Mọi số liệu độ trễ dựa vào dự đoán của MBTA (lạc quan hơn thực tế), không so cùng loại với lịch sử | Tính lúc xe thực sự qua trạm từ vị trí xe (Spark, bảng `stop_passage`); dự đoán chỉ còn trong khung thông tin | Đối chiếu 53.629 lượt: lệch trung vị 12 giây, 98,8% dưới 1 phút so với ước lượng cũ; truy vấn dashboard 0,1–0,9 giây; bảng so sánh giờ so cùng loại (thực tế–thực tế) |

## 3. Bài học chung

- Bảng lớn (~1 triệu dòng) không nên broadcast, nhất là trong streaming: chia sẵn theo khóa và giữ trong bộ nhớ executor.
- File lớn đi qua đĩa tạm, không đọc cả file vào RAM của driver.
- Đặt giới hạn RAM cho từng pod: thiếu RAM thì chỉ pod đó khởi động lại, không làm treo cả WSL2.
- Trên một máy 8 nhân, thêm executor chỉ có lợi đến 2; muốn mở rộng tiếp cần thêm partition Kafka và thêm máy.
