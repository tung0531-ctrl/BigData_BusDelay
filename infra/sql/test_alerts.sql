-- Test hàm refresh_alerts() bằng dữ liệu dựng sẵn ở thời điểm tương lai (hàm chỉ thấy dữ liệu test), chạy trong
-- một transaction rồi ROLLBACK: không để lại gì. Chạy: sh infra/sql/test_alerts.sh
BEGIN;
CREATE TEMP TABLE _t AS SELECT date_trunc('minute', now() + INTERVAL '1 day') AS t0;

-- Mức thường lệ 60 giây cho tuyến TR1, TR2 ở giờ/loại ngày của t0 (giờ Boston)
INSERT INTO report_route_hour_year (year, route_id, day_type, hour, n, avg_delay_sec)
SELECT 2025, r, CASE WHEN extract(isodow FROM t0 AT TIME ZONE 'America/New_York') IN (6, 7) THEN 'cuối tuần' ELSE 'ngày thường' END,
       extract(hour FROM t0 AT TIME ZONE 'America/New_York')::int, 1000, 60
FROM _t, unnest(ARRAY['TR1', 'TR2', 'TR5', 'TR6']) r;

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
-- Quy tắc so sánh (15/12): K1 trễ 8 phút, hai xe kia sớm 10 phút -> chênh 18 phút nhưng chưa quá 10 phút: không báo;
-- M1 một mình trên TR6 (có mức thường lệ 1 phút) -> so với thường lệ; N1 một mình trên TR7 (không có gì để so) -> không báo;
-- P1, P2: chỉ 1 xe khác, tuyến không có số liệu các năm -> không báo; Q0 chưa qua trạm nào -> không tính vào TB của TR2
SELECT pg_temp.put('K1', 'k1', 'TR9', 0, 42.50, -71.10, 5, 480), pg_temp.put('K2', 'k2', 'TR9', 0, 42.51, -71.10, 5, -600),
       pg_temp.put('K3', 'k3', 'TR9', 0, 42.52, -71.10, 5, -600), pg_temp.put('M1', 'm1', 'TR6', 0, 42.53, -71.10, 5, 1500),
       pg_temp.put('N1', 'n1', 'TR7', 0, 42.54, -71.10, 5, 1500), pg_temp.put('P1', 'p1', 'TR8', 0, 42.55, -71.10, 5, 1800),
       pg_temp.put('P2', 'p2', 'TR8', 0, 42.56, -71.10, 5, 0), pg_temp.put('Q0', 'q0', 'TR2', 0, 42.57, -71.10, 1, NULL);
-- Z1 luôn có vị trí mỗi phút: nguồn dữ liệu không bị ngắt
SELECT pg_temp.put('Z1', 'z1', 'TR10', m, 42.60 + m * 0.01, -71.10, 5, NULL) FROM generate_series(-60, 9) m;
DO $$ DECLARE f record; BEGIN
  ASSERT (SELECT string_agg(vehicle_id || ':' || ref_kind, ' ' ORDER BY vehicle_id) FROM fleet_at((SELECT t0 FROM _t)) WHERE is_late)
         = 'B1:others M1:usual', 'quy tắc so sánh sai';
  SELECT * INTO f FROM fleet_at((SELECT t0 FROM _t)) WHERE vehicle_id = 'B1';
  ASSERT f.n_other = 2 AND f.ref_sec = 60, 'TB xe khác chỉ gồm 2 xe có số đo (B2, B3), không gồm chính nó và Q0';
  ASSERT compare_note(f.delay_sec, f.ref_kind, f.n_other, f.ref_sec)
         = 'Trễ 25.0 phút; TB 2 xe khác cùng tuyến 1.0 phút; chênh 24.0 phút', 'câu giải thích sai';
  ASSERT (SELECT compare_note(delay_sec, ref_kind, n_other, ref_sec) FROM fleet_at((SELECT t0 FROM _t)) WHERE vehicle_id = 'M1')
         LIKE '%thường lệ%chỉ có 0 xe khác%', 'so với thường lệ phải ghi rõ';
  RAISE NOTICE 'Bước 0 OK: B1 so với 2 xe khác, M1 so với thường lệ; K1, N1, P1 không bị báo; xe chưa có số đo không tính vào TB';
END $$;
SELECT refresh_alerts((SELECT t0 FROM _t));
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
SELECT refresh_alerts((SELECT t0 + INTERVAL '3 minutes' FROM _t));
DO $$ BEGIN
  ASSERT (SELECT count(*) FROM alert WHERE ended_at IS NULL AND subject IN ('TR1', 'B1', 'S1', 'L1')) = 4, 'bước 2 phải có 4 cảnh báo mở';
  ASSERT (SELECT started_at FROM alert WHERE kind = 'vehicle_late' AND subject = 'B1' AND ended_at IS NULL)
         = (SELECT t0 FROM _t), 'B1 phải tính từ lúc bắt đầu trễ (t0)';
  ASSERT (SELECT detail FROM open_alerts_at((SELECT t0 + INTERVAL '3 minutes' FROM _t)) WHERE subject = 'B1')
         = 'Trễ 25.0 phút; TB 2 xe khác cùng tuyến 1.0 phút; chênh 24.0 phút', 'cảnh báo hiển thị phải khớp fleet_at';
  RAISE NOTICE 'Bước 2 OK: mở thêm vehicle_late B1, bắt đầu từ t0';
END $$;

-- Bước 3 (t0 + 4 phút): mọi thứ bình thường lại -> chưa đóng ngay (chờ 2 phút chống nhấp nháy)
SELECT pg_temp.put('A1', 'a1', 'TR1', 4, 42.30, -71.12, 7, 100), pg_temp.put('A2', 'a2', 'TR1', 4, 42.31, -71.12, 7, 100),
       pg_temp.put('A3', 'a3', 'TR1', 4, 42.32, -71.12, 7, 100),
       pg_temp.put('B1', 'b1', 'TR2', 4, 42.33, -71.12, 7, 60), pg_temp.put('B2', 'b2', 'TR2', 4, 42.34, -71.12, 7, 60),
       pg_temp.put('B3', 'b3', 'TR2', 4, 42.35, -71.12, 7, 60),
       pg_temp.put('S1', 's1', 'TR3', 4, 42.37, -71.12, 8, 100),
       pg_temp.put('L1', 'l1', 'TR4', 4, 42.38, -71.12, 9, 120);
SELECT refresh_alerts((SELECT t0 + INTERVAL '4 minutes' FROM _t));
DO $$ BEGIN
  ASSERT (SELECT count(*) FROM alert WHERE ended_at IS NULL AND subject IN ('TR1', 'B1', 'S1', 'L1')) = 4,
         'bước 3: điều kiện vừa hết, cảnh báo vẫn phải mở';
  ASSERT NOT EXISTS (SELECT 1 FROM open_alerts_at((SELECT t0 + INTERVAL '4 minutes' FROM _t)) WHERE subject IN ('TR1', 'B1', 'S1', 'L1')),
         'điều kiện hết thì màn hình không hiện nữa, dù sự việc chờ 2 phút mới đóng';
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

-- Bước 5: nguồn dữ liệu ngắt 20 phút rồi có lại -> các xe biến mất trong lúc ngắt không bị báo mất tín hiệu
SELECT pg_temp.put('Z1', 'z1', 'TR10', m, 42.60 + m * 0.01, -71.10, 5, NULL) FROM generate_series(30, 33) m;
SELECT refresh_alerts_range((SELECT t0 + INTERVAL '10 minutes' FROM _t), (SELECT t0 + INTERVAL '33 minutes' FROM _t));
DO $$ BEGIN
  ASSERT NOT EXISTS (SELECT 1 FROM alert WHERE kind = 'signal_lost' AND started_at > (SELECT t0 + INTERVAL '9 minutes' FROM _t)),
         'nguồn dữ liệu ngắt không phải là xe mất tín hiệu';
  RAISE NOTICE 'Bước 5 OK: nguồn dữ liệu ngắt 20 phút không sinh cảnh báo mất tín hiệu sai';
END $$;

-- Bước 6: stream vừa bật, đang đuổi kịp: dữ liệu phút 40–47 ghi dồn một lúc, mốc đã đủ nhảy từ 39 tới 47 -> đánh giá bù như thể
-- chạy đúng lúc; lượt qua trạm đầu tiên (chưa từng thấy xe trước đó) bị đánh dấu, không dùng làm số đo
UPDATE stream_progress SET ready_ts = (SELECT t0 + INTERVAL '39 minutes' FROM _t);
SELECT pg_temp.put('Z1', 'z1', 'TR10', m, 42.60 + m * 0.01, -71.10, 5, NULL) FROM generate_series(34, 47) m;
SELECT pg_temp.put('R' || i, 'r' || i, 'TR11', m, 42.70 + i * 0.01 + m * 0.001, -71.10, m - 35, CASE i WHEN 1 THEN 1500 ELSE 60 END)
FROM generate_series(1, 3) i, generate_series(40, 47) m;
SELECT advance_ready((SELECT t0 + INTERVAL '47 minutes' FROM _t));
DO $$ BEGIN
  ASSERT (SELECT array_agg(DISTINCT stop_sequence) FROM stop_passage WHERE trip_id = 'r1' AND first_sight) = ARRAY[5], 'chỉ lượt đầu bị đánh dấu';
  ASSERT (SELECT started_at FROM alert WHERE kind = 'vehicle_late' AND subject = 'R1' AND ended_at IS NULL)
         = (SELECT t0 + INTERVAL '41 minutes' FROM _t), 'đánh giá bù phải ra đúng lúc bắt đầu (phút 41)';
  ASSERT (SELECT ready_ts FROM stream_progress) = (SELECT t0 + INTERVAL '47 minutes' FROM _t), 'phải công bố mốc mới';
  ASSERT advance_ready((SELECT t0 + INTERVAL '45 minutes' FROM _t)) = (SELECT t0 + INTERVAL '47 minutes' FROM _t), 'mốc không được lùi';
  ASSERT (SELECT bool_and(x.n = (SELECT count(*) FROM fleet_at(x.ts))) FROM (SELECT ts, sum(n) AS n FROM status_snapshot
          WHERE ts BETWEEN (SELECT t0 + INTERVAL '40 minutes' FROM _t) AND (SELECT t0 + INTERVAL '47 minutes' FROM _t)
            AND status NOT IN ('route_abnormal', 'lost') GROUP BY 1) x), 'ảnh chụp bù phải đúng giờ của mốc, không phải giờ màn hình';
  RAISE NOTICE 'Bước 6 OK: đuổi kịp thì đánh giá bù theo từng phút, lượt đầu sau khi ngắt không dùng, mốc không lùi';
END $$;

\echo == Cảnh báo đã sinh trong test (sẽ bị ROLLBACK):
SELECT kind, subject, started_at - (SELECT t0 FROM _t) AS bat_dau, ended_at - (SELECT t0 FROM _t) AS ket_thuc, detail
FROM alert WHERE subject IN ('TR1', 'B1', 'S1', 'L1') ORDER BY started_at, kind;
ROLLBACK;
