-- Bảng của hệ thống trong database busdelay. Chạy lại nhiều lần không sao.
-- Áp dụng: sh infra/sql/apply.sh

-- Vị trí xe (mỗi dòng một bản tin VehiclePositions, đã bỏ trùng). Giữ 4 tuần.
CREATE TABLE IF NOT EXISTS vehicle_position (
  ts                    timestamptz NOT NULL,   -- thời điểm của vị trí (timestamp trong bản tin)
  vehicle_id            text NOT NULL,
  trip_id               text,
  route_id              text,
  direction_id          smallint,
  lat                   double precision,
  lon                   double precision,
  bearing               real,
  current_status        text,
  stop_id               text,
  current_stop_sequence int,
  occupancy_status      text,
  fetched_at            timestamptz NOT NULL,   -- lúc bộ thu tải về
  PRIMARY KEY (vehicle_id, ts)
);
SELECT create_hypertable('vehicle_position', by_range('ts', INTERVAL '1 day'), if_not_exists => TRUE);

-- Độ trễ tại trạm kế tiếp của từng chuyến, mỗi bản tin TripUpdates một dòng. Giữ 4 tuần.
CREATE TABLE IF NOT EXISTS delay_event (
  ts            timestamptz NOT NULL,           -- thời điểm của bản tin TripUpdates
  trip_id       text NOT NULL,
  route_id      text,
  direction_id  smallint,
  vehicle_id    text,
  stop_id       text,                           -- trạm kế tiếp
  stop_sequence int,
  scheduled_ts  timestamptz,                    -- giờ theo lịch tại trạm đó
  predicted_ts  timestamptz,                    -- giờ dự đoán của MBTA
  delay_sec     int,                            -- predicted_ts - scheduled_ts
  delay_level   text,                           -- early / on_time / late / severe
  fetched_at    timestamptz NOT NULL,
  PRIMARY KEY (trip_id, ts)
);
SELECT create_hypertable('delay_event', by_range('ts', INTERVAL '1 day'), if_not_exists => TRUE);

-- Spark tính theo cửa sổ 1 phút: mỗi chuyến lấy độ trễ mới nhất trong phút, rồi gộp theo tuyến. Giữ lâu dài.
CREATE TABLE IF NOT EXISTS route_delay_1m (
  bucket         timestamptz NOT NULL,          -- đầu phút
  route_id       text NOT NULL,
  trips          int,                           -- số chuyến có dữ liệu trong phút
  avg_delay_sec  double precision,
  max_delay_sec  int,
  late_trips     int,                           -- trễ trên 5 phút
  severe_trips   int,                           -- trễ trên 10 phút
  PRIMARY KEY (route_id, bucket)
);
SELECT create_hypertable('route_delay_1m', by_range('bucket', INTERVAL '7 days'), if_not_exists => TRUE);

-- Theo giờ: TimescaleDB tự tính từ bảng phút (continuous aggregate). Giữ lâu dài.
-- avg_delay_sec là trung bình của các phút (không trọng số theo số chuyến).
CREATE MATERIALIZED VIEW IF NOT EXISTS route_delay_1h WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', bucket) AS bucket,
       route_id,
       avg(avg_delay_sec)  AS avg_delay_sec,
       max(max_delay_sec)  AS max_delay_sec,
       sum(trips)          AS trip_minutes,
       sum(late_trips)     AS late_trip_minutes,
       sum(severe_trips)   AS severe_trip_minutes
FROM route_delay_1m
GROUP BY 1, 2
WITH NO DATA;
SELECT add_continuous_aggregate_policy('route_delay_1h',
  start_offset => INTERVAL '3 days', end_offset => INTERVAL '1 hour',
  schedule_interval => INTERVAL '30 minutes', if_not_exists => TRUE);

-- Độ trễ THỰC TẾ (ước lượng) khi xe đến trạm. delay_event là độ trễ DỰ ĐOÁN tại trạm kế tiếp; feed của MBTA không có
-- giờ đến thực tế, nên lấy bản dự đoán CUỐI CÙNG được đưa ra khi xe còn cách trạm không quá 60 giây làm giờ đến.
-- Mỗi chuyến tại mỗi trạm một dòng; giữ lâu dài. Kiểm chứng với lúc xe báo STOPPED_AT (ghi chú triển khai).
CREATE MATERIALIZED VIEW IF NOT EXISTS stop_arrival WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 day', ts) AS day,
       trip_id,
       stop_sequence,
       last(route_id, ts)     AS route_id,
       last(vehicle_id, ts)   AS vehicle_id,
       last(stop_id, ts)      AS stop_id,
       last(scheduled_ts, ts) AS scheduled_ts,
       last(predicted_ts, ts) AS arrival_ts,
       last(delay_sec, ts)    AS delay_sec,
       max(ts)                AS observed_at
FROM delay_event
WHERE predicted_ts <= ts + INTERVAL '60 seconds'
GROUP BY 1, 2, 3
WITH NO DATA;
SELECT add_continuous_aggregate_policy('stop_arrival',
  start_offset => INTERVAL '3 days', end_offset => INTERVAL '5 minutes',
  schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);

-- Giữ dữ liệu chi tiết 4 tuần (quyết định 13/12). Chính sách nén chưa đặt: chờ chốt mốc thời gian.
SELECT add_retention_policy('vehicle_position', INTERVAL '4 weeks', if_not_exists => TRUE);
SELECT add_retention_policy('delay_event', INTERVAL '4 weeks', if_not_exists => TRUE);

-- Bảng tạm để Spark ghi từng lô rồi upsert sang bảng chính (Spark JDBC không tự upsert được).
CREATE TABLE IF NOT EXISTS stg_vehicle_position (LIKE vehicle_position);
CREATE TABLE IF NOT EXISTS stg_delay_event (LIKE delay_event);
CREATE TABLE IF NOT EXISTS stg_route_delay_1m (LIKE route_delay_1m);
