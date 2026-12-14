-- Test hàm refresh_alerts() bằng dữ liệu dựng sẵn ở thời điểm tương lai (hàm chỉ thấy dữ liệu test), chạy trong
-- một transaction rồi ROLLBACK: không để lại gì. Chạy: sh infra/sql/test_alerts.sh
BEGIN;
CREATE TEMP TABLE _t AS SELECT date_trunc('minute', now() + INTERVAL '1 day') AS t0;

-- Mức thường lệ 60 giây cho tuyến TR1, TR2 ở giờ/loại ngày của t0 (giờ Boston)
INSERT INTO report_route_hour
SELECT r, CASE WHEN extract(isodow FROM t0 AT TIME ZONE 'America/New_York') IN (6, 7) THEN 'cuối tuần' ELSE 'ngày thường' END,
       extract(hour FROM t0 AT TIME ZONE 'America/New_York')::int, 1000, 60
FROM _t, unnest(ARRAY['TR1', 'TR2', 'TR5']) r;

-- Hàm tiện: ghi một vị trí và (nếu có) một bản tin dự đoán + một lần qua trạm (độ trễ thực tế) của xe v, chuyến tr, tuyến rt, lúc t0 + phút m
CREATE FUNCTION pg_temp.put(v text, tr text, rt text, m numeric, lat float8, lon float8, seq int, delay int)
RETURNS void LANGUAGE sql AS $$
  INSERT INTO vehicle_position (ts, vehicle_id, trip_id, route_id, lat, lon, current_status, current_stop_sequence, fetched_at)
  SELECT t0 + make_interval(secs => m * 60), v, tr, rt, lat, lon, 'IN_TRANSIT_TO', seq, t0 FROM _t;
  INSERT INTO delay_event (ts, trip_id, route_id, vehicle_id, stop_sequence, delay_sec, fetched_at)
  SELECT t0 + make_interval(secs => m * 60), tr, rt, v, seq + 1, delay, t0 FROM _t WHERE delay IS NOT NULL;
  -- độ trễ thực tế: xe vừa qua trạm seq lúc này, trễ `delay` giây so với lịch
  INSERT INTO stop_passage (trip_id, stop_sequence, scheduled_ts, route_id, vehicle_id, passed_ts, delay_sec)
  SELECT tr, seq, t0 + make_interval(secs => m * 60 - delay), rt, v, t0 + make_interval(secs => m * 60), delay
  FROM _t WHERE delay IS NOT NULL ON CONFLICT DO NOTHING;
$$;

-- Bước 1 (t0): TR1 cả tuyến trễ; B1 trễ hơn các xe khác cùng TR2; S1 đứng yên 10 phút; L1 mất tín hiệu từ t0 - 7 phút;
-- TR5 trễ hơn thường lệ 12 phút (< ngưỡng 15 phút) -> không báo;
-- E1 cũng im lặng từ t0 - 7 phút nhưng đang ở bến cuối (trạm 9/9) -> hết chuyến, không phải mất tín hiệu;
-- E2 im lặng khi còn 2 trạm tới bến cuối (trạm 18/20) -> coi như hết chuyến, không báo
INSERT INTO trip_last_stop VALUES ('l1', 20), ('s1', 20), ('e1', 9), ('e2', 20) ON CONFLICT (trip_id) DO NOTHING;
SELECT pg_temp.put('E1', 'e1', 'TR4', -7, 42.39, -71.10, 9, 30), pg_temp.put('E2', 'e2', 'TR4', -7, 42.41, -71.10, 18, 30);
SELECT pg_temp.put('C' || i, 'c' || i, 'TR5', 0, 42.40 + i * 0.01, -71.10, 5, 780) FROM generate_series(1, 3) i;
SELECT pg_temp.put('A1', 'a1', 'TR1', 0, 42.30, -71.10, 5, 1300), pg_temp.put('A2', 'a2', 'TR1', 0, 42.31, -71.10, 5, 1250),
       pg_temp.put('A3', 'a3', 'TR1', 0, 42.32, -71.10, 5, 1200),
       pg_temp.put('B1', 'b1', 'TR2', 0, 42.33, -71.10, 5, 1500), pg_temp.put('B2', 'b2', 'TR2', 0, 42.34, -71.10, 5, 60),
       pg_temp.put('B3', 'b3', 'TR2', 0, 42.35, -71.10, 5, 60),
       pg_temp.put('L1', 'l1', 'TR4', -7, 42.37, -71.10, 4, 120);
SELECT pg_temp.put('S1', 's1', 'TR3', m, 42.36 + m * 0.00001, -71.10, 7, CASE WHEN m = 0 THEN 100 END)
FROM generate_series(-10, 0) m;
SELECT refresh_alerts();
DO $$ BEGIN
  ASSERT (SELECT string_agg(kind || ':' || subject, ' ' ORDER BY kind, subject) FROM alert
          WHERE ended_at IS NULL AND subject IN ('TR1', 'B1', 'S1', 'L1', 'E1', 'E2', 'TR5'))
         = 'route_abnormal:TR1 signal_lost:L1 stationary:S1', 'bước 1 sai';
  ASSERT EXISTS (SELECT 1 FROM alert_candidate WHERE kind = 'vehicle_late' AND subject = 'B1'), 'B1 phải là ứng viên';
  RAISE NOTICE 'Bước 1 OK: mở 3 cảnh báo, B1 mới là ứng viên (chưa đủ 3 phút), E1 ở bến cuối, E2 còn 2 trạm và TR5 (trễ hơn thường lệ 12 phút) không bị báo';
END $$;

-- Bước 2 (t0 + 3 phút): B1 vẫn trễ -> đủ 3 phút -> mở
SELECT pg_temp.put('A1', 'a1', 'TR1', 3, 42.30, -71.11, 6, 1300), pg_temp.put('A2', 'a2', 'TR1', 3, 42.31, -71.11, 6, 1250),
       pg_temp.put('A3', 'a3', 'TR1', 3, 42.32, -71.11, 6, 1200),
       pg_temp.put('B1', 'b1', 'TR2', 3, 42.33, -71.11, 6, 1500), pg_temp.put('B2', 'b2', 'TR2', 3, 42.34, -71.11, 6, 60),
       pg_temp.put('B3', 'b3', 'TR2', 3, 42.35, -71.11, 6, 60),
       pg_temp.put('S1', 's1', 'TR3', 3, 42.36, -71.10, 7, 100);
SELECT refresh_alerts();
DO $$ BEGIN
  ASSERT (SELECT count(*) FROM alert WHERE ended_at IS NULL AND subject IN ('TR1', 'B1', 'S1', 'L1')) = 4, 'bước 2 phải có 4 cảnh báo mở';
  ASSERT (SELECT started_at FROM alert WHERE kind = 'vehicle_late' AND subject = 'B1' AND ended_at IS NULL)
         = (SELECT t0 FROM _t), 'B1 phải tính từ lúc bắt đầu trễ (t0)';
  RAISE NOTICE 'Bước 2 OK: mở thêm vehicle_late B1, bắt đầu từ t0';
END $$;

-- Bước 3 (t0 + 4 phút): mọi thứ bình thường lại -> chưa đóng ngay (chờ 2 phút chống nhấp nháy)
SELECT pg_temp.put('A1', 'a1', 'TR1', 4, 42.30, -71.12, 7, 100), pg_temp.put('A2', 'a2', 'TR1', 4, 42.31, -71.12, 7, 100),
       pg_temp.put('A3', 'a3', 'TR1', 4, 42.32, -71.12, 7, 100),
       pg_temp.put('B1', 'b1', 'TR2', 4, 42.33, -71.12, 7, 60), pg_temp.put('B2', 'b2', 'TR2', 4, 42.34, -71.12, 7, 60),
       pg_temp.put('B3', 'b3', 'TR2', 4, 42.35, -71.12, 7, 60),
       pg_temp.put('S1', 's1', 'TR3', 4, 42.37, -71.12, 8, 100),
       pg_temp.put('L1', 'l1', 'TR4', 4, 42.38, -71.12, 9, 120);
SELECT refresh_alerts();
DO $$ BEGIN
  ASSERT (SELECT count(*) FROM alert WHERE ended_at IS NULL AND subject IN ('TR1', 'B1', 'S1', 'L1')) = 4,
         'bước 3: điều kiện vừa hết, cảnh báo vẫn phải mở';
  RAISE NOTICE 'Bước 3 OK: điều kiện vừa hết, cảnh báo còn mở trong 2 phút chờ';
END $$;

-- Bước 4 (t0 + 9 phút): đã bình thường liên tục > 2 phút -> đóng, giờ kết thúc = lần cuối còn đúng (t0 + 3)
SELECT pg_temp.put('A1', 'a1', 'TR1', 9, 42.30, -71.13, 8, 100), pg_temp.put('A2', 'a2', 'TR1', 9, 42.31, -71.13, 8, 100),
       pg_temp.put('A3', 'a3', 'TR1', 9, 42.32, -71.13, 8, 100),
       pg_temp.put('B1', 'b1', 'TR2', 9, 42.33, -71.13, 8, 60), pg_temp.put('B2', 'b2', 'TR2', 9, 42.34, -71.13, 8, 60),
       pg_temp.put('B3', 'b3', 'TR2', 9, 42.35, -71.13, 8, 60),
       pg_temp.put('S1', 's1', 'TR3', 9, 42.38, -71.13, 9, 100),
       pg_temp.put('L1', 'l1', 'TR4', 9, 42.39, -71.13, 10, 120);
SELECT refresh_alerts();
DO $$ BEGIN
  ASSERT NOT EXISTS (SELECT 1 FROM alert WHERE ended_at IS NULL AND subject IN ('TR1', 'B1', 'S1', 'L1')), 'bước 4 phải đóng hết';
  ASSERT (SELECT count(*) FROM alert WHERE subject IN ('TR1', 'B1', 'S1', 'L1')
          AND ended_at = (SELECT t0 + INTERVAL '3 minutes' FROM _t)) = 4, 'cả 4 phải kết thúc lúc t0 + 3 phút';
  ASSERT (SELECT count(*) FROM alert WHERE subject IN ('TR1', 'B1', 'S1', 'L1')) = 4, 'mỗi sự việc chỉ một dòng';
  RAISE NOTICE 'Bước 4 OK: đóng cả 4 cảnh báo, kết thúc tính từ lần cuối điều kiện còn đúng';
END $$;

\echo == Cảnh báo đã sinh trong test (sẽ bị ROLLBACK):
SELECT kind, subject, started_at - (SELECT t0 FROM _t) AS bat_dau, ended_at - (SELECT t0 FROM _t) AS ket_thuc, detail
FROM alert WHERE subject IN ('TR1', 'B1', 'S1', 'L1') ORDER BY started_at, kind;
ROLLBACK;
