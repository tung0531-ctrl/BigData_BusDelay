# Gói xem thử

Xem dashboard xe buýt MBTA với dữ liệu mẫu đã thu: từ 0h ngày 13/12/2026 (Chủ nhật) tới 14h05 ngày 14/12/2026 (thứ Hai), giờ Boston. Gói chỉ có TimescaleDB và Grafana, **không có dữ liệu trực tiếp** và không chạy Kafka, Spark, Airflow.

## Cần có

- Docker Desktop (Windows, macOS) hoặc Docker Engine kèm Compose (Linux), đang chạy.
- Khoảng 2 GB RAM trống, 7 GB ổ đĩa, và mạng cho lần chạy đầu (nền bản đồ thì lúc nào cũng cần mạng).

## Chạy

Tải repo về (nút Code → Download ZIP, hoặc `git clone`), mở terminal trong thư mục repo:

```
cd demo
docker compose up -d
```

Lần đầu Docker tải image và dữ liệu mẫu (~53 MB) rồi nạp vào database; lệnh chỉ trả về khi đã nạp xong. Sau đó mở http://localhost:3000, không cần đăng nhập.

- **Bản đồ** mở ra ở giờ cuối của dữ liệu mẫu và đứng yên ở đó.
- **Xem xe chạy:** chọn một mốc ở ô "Phát lại từ" (ví dụ 14/12 08:00) và tốc độ 30x hoặc 60x.
- Bấm vào xe để xem chi tiết và lịch sử hành trình. Báo cáo các năm 2020–2026: menu Dashboards → Xe buýt MBTA → báo cáo định kỳ.

## Tắt, gỡ

```
docker compose stop       # tắt, lần sau "docker compose up -d" là chạy lại ngay
docker compose down -v    # gỡ hẳn, xóa cả dữ liệu mẫu đã nạp
```

## Khi có lỗi

- **Cổng 3000 đang bận:** tạo file `demo/.env` với một dòng `BUSDELAY_PORT=3001`, chạy lại, mở http://localhost:3001.
- **Không tải được dữ liệu mẫu:** tải tay file ghi ở `SAMPLE_URL` trong [sample.env](sample.env), đặt vào thư mục `demo/data/` rồi chạy lại.
- **Lần nạp đầu bị ngắt giữa chừng** (lệnh báo `dependency failed to start`, container `db` exited): `docker compose down -v` rồi chạy lại từ đầu.
- **Lệnh chạy xong mà không mở được trang:** chờ khoảng nửa phút; vẫn không được thì xem `docker compose logs grafana`, thường do không tải được plugin biểu đồ (cần mạng), có mạng lại thì chạy `docker compose up -d`.
- **Vừa cập nhật repo lên bản mới:** `docker compose down -v` rồi `docker compose up -d`, để database khớp với dashboard mới.
- Xem thông báo lỗi: `docker compose logs`.

Mật khẩu được sinh ngẫu nhiên trên từng máy, database không mở cổng ra ngoài, Grafana chỉ mở trên chính máy đó. Cần quyền quản trị Grafana thì đăng nhập `admin` với mật khẩu lấy bằng `docker compose exec grafana cat /files/grafana_admin_password`.

## Nguồn dữ liệu

Dữ liệu xe buýt và lịch chạy do MassDOT/MBTA cung cấp theo [MassDOT Developers License Agreement](https://cdn.mbta.com/sites/default/files/2023-08/mbta-massdot-develop-license-agreement.pdf); dữ liệu thời tiết từ [Open-Meteo.com](https://open-meteo.com/) (CC BY 4.0). Đã lọc và tính toán lại. Đây là đồ án sinh viên, không phải sản phẩm của MBTA hay MassDOT.

## Tạo lại dữ liệu mẫu (người phát triển)

Đổi khoảng thời gian `T0`, `T1` trong [export_sample.sh](export_sample.sh) và tên file, đường dẫn trong `sample.env`, bật TimescaleDB, rồi chạy `bash demo/export_sample.sh` trong WSL từ thư mục repo. Đưa file ở `demo/data/` lên GitHub Releases đúng với `SAMPLE_URL`.
