-- Hàm dùng chung cho dashboard Grafana (quyết định 14/12, theo "Mô tả chức năng"). Áp dụng: sh infra/sql/apply.sh
-- Bộ lọc nhận mảng text; phần tử '__all' = không lọc (Grafana gửi khi chọn "All").
--
-- Trạng thái xe: mức trễ (một trong early/on_time/late/severe/unknown) + 2 cờ (abnormal = trễ bất thường,
-- stationary = đứng yên); xe mất tín hiệu có trạng thái lost và được ưu tiên (không xét mức trễ).
--   Sớm: sớm hơn lịch trên 5 phút; Đúng giờ: -5..+5 phút; Trễ nhẹ: 5–10 phút; Trễ nghiêm trọng: trên 10 phút;
--   Trễ bất thường / Đứng yên / Mất kết nối: theo cảnh báo trong bảng alert (refresh_alerts).

CREATE INDEX IF NOT EXISTS alert_vehicle ON alert (vehicle_id, kind, started_at);

CREATE OR REPLACE FUNCTION delay_status(d double precision) RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE WHEN d IS NULL THEN 'unknown' WHEN d < -300 THEN 'early' WHEN d <= 300 THEN 'on_time'
              WHEN d <= 600 THEN 'late' ELSE 'severe' END $$;

CREATE OR REPLACE FUNCTION status_label(s text) RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE s WHEN 'early' THEN 'Sớm' WHEN 'on_time' THEN 'Đúng giờ' WHEN 'late' THEN 'Trễ nhẹ'
                WHEN 'severe' THEN 'Trễ nghiêm trọng' WHEN 'abnormal' THEN 'Trễ bất thường' WHEN 'stationary' THEN 'Đứng yên'
                WHEN 'lost' THEN 'Mất kết nối' ELSE 'Không rõ' END $$;

-- mã số để tô màu trên bản đồ
CREATE OR REPLACE FUNCTION status_code(s text) RETURNS integer LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE s WHEN 'early' THEN 0 WHEN 'on_time' THEN 1 WHEN 'late' THEN 2 WHEN 'severe' THEN 3
                WHEN 'lost' THEN 5 ELSE 4 END $$;

CREATE OR REPLACE FUNCTION pick(arr text[], v text) RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
  SELECT '__all' = ANY(arr) OR v = ANY(arr) $$;

-- Có cờ cảnh báo loại k của xe v tại thời điểm t không
CREATE OR REPLACE FUNCTION had_alert(v text, k text, t timestamptz) RETURNS boolean LANGUAGE sql STABLE AS $$
  SELECT EXISTS (SELECT 1 FROM alert a WHERE a.vehicle_id = v AND a.kind = k AND a.started_at <= t
                 AND coalesce(a.ended_at, a.updated_at) >= t) $$;

-- Cửa sổ quan sát. Mốc kết thúc ~ bây giờ = xem trực tiếp: bản đồ hiện vị trí hiện tại, thống kê tính từ 0h hôm nay
-- (giờ Boston). Ngược lại = phát lại: [t_from = mốc bắt đầu, t_to = giờ đang phát (play_clock)].
CREATE OR REPLACE FUNCTION view_window(t_from timestamptz, t_to timestamptz)
RETURNS TABLE (live boolean, t0 timestamptz, t1 timestamptz) LANGUAGE sql STABLE AS $$
  SELECT l,
         CASE WHEN l THEN date_trunc('day', now() AT TIME ZONE 'America/New_York') AT TIME ZONE 'America/New_York' ELSE t_from END,
         CASE WHEN l THEN now() ELSE t_to END
  FROM (SELECT t_to > now() - INTERVAL '1 minute' AS l) x $$;

-- Giờ đang phát khi phát lại (quyết định 14/12 tối): p = mốc bắt đầu (epoch giây; 0 = xem trực tiếp), s = lúc bắt đầu
-- phát (epoch, biến ẩn Grafana tính khi tải trang/đổi mốc/đổi tốc độ), k = tốc độ. Đuổi kịp hiện tại thì thành trực tiếp.
CREATE OR REPLACE FUNCTION play_clock(p bigint, s bigint, k integer) RETURNS timestamptz LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN p = 0 THEN now() ELSE least(now(), to_timestamp(p) + (now() - to_timestamp(s)) * k) END $$;

-- Lọc theo trạng thái: khớp mức trễ, hoặc khớp cờ
CREATE OR REPLACE FUNCTION status_match(statuses text[], s text, abnormal boolean, stationary boolean)
RETURNS boolean LANGUAGE sql IMMUTABLE AS $$
  SELECT '__all' = ANY(statuses) OR s = ANY(statuses)
         OR (abnormal AND 'abnormal' = ANY(statuses)) OR (stationary AND 'stationary' = ANY(statuses)) $$;

-- Độ trễ THỰC TẾ của chuyến tại thời điểm `at`: lần qua trạm gần nhất (bảng stop_passage, trong 3 giờ trước `at`).
CREATE OR REPLACE FUNCTION trip_passage(trip text, at timestamptz)
RETURNS TABLE (delay_sec integer, stop_id text, passed_ts timestamptz) LANGUAGE sql STABLE AS $$
  SELECT s.delay_sec, s.stop_id, s.passed_ts FROM stop_passage s
  WHERE s.trip_id = trip AND s.passed_ts <= at AND s.passed_ts > at - INTERVAL '3 hours'
    AND s.scheduled_ts > at - INTERVAL '8 hours'
  ORDER BY s.passed_ts DESC LIMIT 1 $$;

-- Trạng thái theo độ trễ thực tế; chuyến chưa qua trạm nào = Đúng giờ (quyết định 14/12: trục trặc đã có cảnh báo đứng
-- yên/mất kết nối), trừ chuyến không có trong lịch đang dùng (vd chuyến tăng cường) = Không rõ.
CREATE OR REPLACE FUNCTION passage_status(d integer, trip text) RETURNS text LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN d IS NOT NULL THEN delay_status(d)
              WHEN EXISTS (SELECT 1 FROM trip_last_stop t WHERE t.trip_id = trip) THEN 'on_time'
              ELSE 'unknown' END $$;

-- Điểm trên bản đồ: ảnh chụp tại thời điểm c = giờ đang xem (trực tiếp: bây giờ; phát lại: giờ đang phát). Mỗi xe một
-- điểm: vị trí mới nhất trong 5 phút trước c; xe đang mất tín hiệu ở vị trí cuối đã biết. Cảnh báo "đang mở tại c":
-- bắt đầu trước c và (chưa đóng, còn được cập nhật trong 5 phút trước c, hoặc đóng sau c).
-- Độ trễ/màu: THỰC TẾ (trip_passage). Dự đoán (delay_event) chỉ để hiện trạm kế tiếp + giờ dự kiến: bản tin mới nhất
-- trước thời điểm của vị trí xe, và chỉ khi trạm dự đoán chưa bị xe đi qua (trạm sắp tới: đang tới k -> k; đang đỗ k -> k+1;
-- sửa 15/12: trước đó hay hiện trạm xe đã qua và "0 phút").
DROP FUNCTION IF EXISTS map_flags(text, timestamptz, timestamptz, text[], text[], text[]);
DROP FUNCTION IF EXISTS map_points(timestamptz, timestamptz, text[], text[], text[]);
CREATE FUNCTION map_points(t_from timestamptz, t_to timestamptz, routes text[], vehicles text[], statuses text[])
RETURNS TABLE (ts timestamptz, lat double precision, lon double precision, vehicle_id text, route_id text,
               delay_min numeric, status text, abnormal boolean, stationary boolean,
               passed_stop text, passed_at timestamptz, next_stop text, next_eta timestamptz, at_ts timestamptz)
LANGUAGE sql STABLE AS $$
WITH w AS (SELECT live, t1 AS c FROM view_window(t_from, t_to)),
act AS (SELECT a.vehicle_id, a.kind FROM alert a, w
        WHERE a.vehicle_id IS NOT NULL AND a.started_at <= w.c
          AND ((a.ended_at IS NULL AND a.updated_at > w.c - INTERVAL '5 minutes') OR a.ended_at >= w.c)),
cur AS (SELECT DISTINCT ON (p.vehicle_id) p.vehicle_id, p.trip_id, p.route_id, p.lat, p.lon, p.ts,
               CASE WHEN p.current_status = 'STOPPED_AT' THEN p.current_stop_sequence + 1 ELSE p.current_stop_sequence END AS up
        FROM vehicle_position p, w WHERE p.ts > w.c - INTERVAL '5 minutes' AND p.ts <= w.c
        ORDER BY p.vehicle_id, p.ts DESC),
lost AS (SELECT DISTINCT ON (p.vehicle_id) p.vehicle_id, p.trip_id, p.route_id, p.lat, p.lon, p.ts
         FROM w, vehicle_position p JOIN act a ON a.vehicle_id = p.vehicle_id AND a.kind = 'signal_lost'
         WHERE p.ts > w.c - INTERVAL '70 minutes' AND p.ts <= w.c AND p.vehicle_id NOT IN (SELECT vehicle_id FROM cur)
         ORDER BY p.vehicle_id, p.ts DESC),
pts AS (
  -- chuyến chưa qua trạm nào: có trong lịch đang nạp (trip_last_stop) = Đúng giờ; không có = Không rõ khi lịch đó còn phủ
  -- giờ đang xem (trực tiếp hoặc trong 1 ngày qua); ngày cũ hơn không còn lịch để so nên coi là Đúng giờ
  SELECT c.ts, c.lat, c.lon, c.vehicle_id, c.route_id, d.delay_sec,
         CASE WHEN d.delay_sec IS NOT NULL OR w.live OR w.c > now() - INTERVAL '1 day' THEN passage_status(d.delay_sec, c.trip_id)
              WHEN c.trip_id IS NOT NULL THEN 'on_time' ELSE 'unknown' END AS status,
         d.stop_id AS passed_stop, d.passed_ts AS passed_at, n.stop_id AS next_stop, n.predicted_ts AS next_eta
  FROM w, cur c
  LEFT JOIN LATERAL trip_passage(c.trip_id, c.ts) d ON true
  LEFT JOIN LATERAL (SELECT e.stop_id, e.predicted_ts FROM (
                       SELECT e.stop_id, e.predicted_ts, e.stop_sequence FROM delay_event e
                       WHERE e.trip_id = c.trip_id AND e.ts <= c.ts AND e.ts > c.ts - INTERVAL '10 minutes'
                       ORDER BY e.ts DESC LIMIT 1) e
                     WHERE e.stop_sequence >= c.up) n ON true
  UNION ALL
  SELECT l.ts, l.lat, l.lon, l.vehicle_id, l.route_id, NULL, 'lost', NULL, NULL, NULL, NULL FROM lost l),
flagged AS (
  SELECT p.*,
         p.status <> 'lost' AND EXISTS (SELECT 1 FROM act a WHERE a.vehicle_id = p.vehicle_id AND a.kind = 'vehicle_late') AS abnormal,
         p.status <> 'lost' AND EXISTS (SELECT 1 FROM act a WHERE a.vehicle_id = p.vehicle_id AND a.kind = 'stationary') AS stationary
  FROM pts p WHERE pick(routes, p.route_id) AND pick(vehicles, p.vehicle_id))
SELECT f.ts, f.lat, f.lon, f.vehicle_id, f.route_id, round(f.delay_sec / 60.0, 1), f.status, f.abnormal, f.stationary,
       coalesce(sp.stop_name, f.passed_stop), f.passed_at, coalesce(sn.stop_name, f.next_stop), f.next_eta, w.c
FROM w, flagged f
LEFT JOIN gtfs_stop sp ON sp.stop_id = f.passed_stop
LEFT JOIN gtfs_stop sn ON sn.stop_id = f.next_stop
WHERE status_match(statuses, f.status, f.abnormal, f.stationary)
$$;

-- Bản ghi độ trễ THỰC TẾ (bảng stop_passage: mỗi lần xe qua một trạm một bản ghi) trong cửa sổ quan sát, đã lọc.
-- Dùng cho các bảng thống kê và so sánh. Giờ địa phương Boston.
CREATE OR REPLACE FUNCTION delay_records(t_from timestamptz, t_to timestamptz, routes text[], vehicles text[], statuses text[])
RETURNS TABLE (ts timestamptz, vehicle_id text, route_id text, delay_sec double precision, status text,
               day_type text, local_hour timestamp)
LANGUAGE sql STABLE AS $$
  SELECT e.passed_ts, e.vehicle_id, e.route_id, e.delay_sec::float8, delay_status(e.delay_sec),
         CASE WHEN extract(isodow FROM e.passed_ts AT TIME ZONE 'America/New_York') IN (6, 7) THEN 'cuối tuần' ELSE 'ngày thường' END,
         date_trunc('hour', e.passed_ts AT TIME ZONE 'America/New_York')
  FROM stop_passage e, view_window(t_from, t_to) w
  WHERE e.passed_ts BETWEEN w.t0 AND w.t1 AND e.scheduled_ts BETWEEN w.t0 - INTERVAL '6 hours' AND w.t1 + INTERVAL '6 hours'
    AND e.vehicle_id IS NOT NULL AND pick(routes, e.route_id) AND pick(vehicles, e.vehicle_id)
    AND ('__all' = ANY(statuses) OR status_match(statuses, delay_status(e.delay_sec),
         'abnormal' = ANY(statuses) AND had_alert(e.vehicle_id, 'vehicle_late', e.passed_ts),
         'stationary' = ANY(statuses) AND had_alert(e.vehicle_id, 'stationary', e.passed_ts)))
$$;
-- Mức trễ TB lịch sử theo ô (tuyến, loại ngày, giờ): năm ngoái và mọi năm đã batch (report_route_hour_year, Spark Batch).
-- Ô thiếu (tuyến tần suất cao MBTA đo theo giãn cách) thì dùng TB cả ngày của tuyến cùng loại ngày.
CREATE OR REPLACE VIEW baseline_cell AS
WITH y AS (SELECT extract(year FROM now())::int - 1 AS last_year),
cell AS (SELECT route_id, day_type, hour,
                sum(n * avg_delay_sec) FILTER (WHERE year = (SELECT last_year FROM y))
                  / nullif(sum(n) FILTER (WHERE year = (SELECT last_year FROM y)), 0) AS last_year_sec,
                sum(n * avg_delay_sec) / nullif(sum(n), 0) AS all_years_sec
         FROM report_route_hour_year GROUP BY 1, 2, 3),
rt AS (SELECT route_id, day_type,
              sum(n * avg_delay_sec) FILTER (WHERE year = (SELECT last_year FROM y))
                / nullif(sum(n) FILTER (WHERE year = (SELECT last_year FROM y)), 0) AS last_year_sec,
              sum(n * avg_delay_sec) / nullif(sum(n), 0) AS all_years_sec
       FROM report_route_hour_year GROUP BY 1, 2)
SELECT rt.route_id, rt.day_type, h AS hour,
       coalesce(cell.last_year_sec, rt.last_year_sec) AS last_year_sec,
       coalesce(cell.all_years_sec, rt.all_years_sec) AS all_years_sec
FROM rt CROSS JOIN generate_series(0, 23) h
LEFT JOIN cell ON cell.route_id = rt.route_id AND cell.day_type = rt.day_type AND cell.hour = h;

-- So sánh TB hiện tại với năm ngoái và mọi năm, theo nhóm: 'route' | 'hour' | 'total'.
-- Mức lịch sử lấy cùng tuyến, cùng loại ngày, cùng giờ với từng bản ghi hiện tại (trọng số = số bản ghi), để so công bằng.
CREATE OR REPLACE FUNCTION compare_delay(grp text, t_from timestamptz, t_to timestamptz,
                                         routes text[], vehicles text[], statuses text[])
RETURNS TABLE (key text, sort_key text, records bigint, now_min numeric, last_year_min numeric, all_years_min numeric)
LANGUAGE sql STABLE AS $$
  WITH r AS (SELECT CASE grp WHEN 'route' THEN d.route_id WHEN 'hour' THEN to_char(d.local_hour, 'DD/MM HH24"h"') ELSE 'Tổng' END AS k,
                    CASE grp WHEN 'route' THEN lpad(regexp_replace(d.route_id, '\D', '', 'g'), 4, '0') || d.route_id
                             WHEN 'hour' THEN to_char(d.local_hour, 'YYYYMMDDHH24') ELSE '' END AS sk,
                    d.delay_sec, b.last_year_sec, b.all_years_sec
             FROM delay_records(t_from, t_to, routes, vehicles, statuses) d
             LEFT JOIN baseline_cell b ON b.route_id = d.route_id AND b.day_type = d.day_type
                                      AND b.hour = extract(hour FROM d.local_hour))
  SELECT k, min(sk), count(*), round((avg(delay_sec) / 60)::numeric, 2),
         round((avg(last_year_sec) / 60)::numeric, 2), round((avg(all_years_sec) / 60)::numeric, 2)
  FROM r GROUP BY k
$$;

-- Biểu tượng ❗ trên bản đồ: kind = vehicle_late (trễ bất thường, đỏ) hoặc stationary (đứng yên, vàng), tại vị trí xe
-- trên bản đồ (trực tiếp hoặc giờ đang phát), kèm chi tiết cảnh báo đang mở lúc đó.
CREATE FUNCTION map_flags(k text, t_from timestamptz, t_to timestamptz, routes text[], vehicles text[], statuses text[])
RETURNS TABLE (lat double precision, lon double precision, vehicle_id text, route_id text, alert text, detail text)
LANGUAGE sql STABLE AS $$
  SELECT m.lat, m.lon, m.vehicle_id, m.route_id, status_label(CASE k WHEN 'vehicle_late' THEN 'abnormal' ELSE k END),
         (SELECT a.detail FROM alert a WHERE a.vehicle_id = m.vehicle_id AND a.kind = k AND a.started_at <= m.at_ts
          ORDER BY a.started_at DESC LIMIT 1)
  FROM map_points(t_from, t_to, routes, vehicles, statuses) m
  WHERE CASE k WHEN 'vehicle_late' THEN m.abnormal ELSE m.stationary END
$$;

-- Màu ô so sánh (bảng Grafana, tuỳ chọn "Styling from field"): xanh nếu thấp hơn mốc (ít trễ hơn TB các năm), đỏ nếu cao hơn.
CREATE OR REPLACE FUNCTION cmp_style(v numeric, base numeric) RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE WHEN v IS NULL OR base IS NULL OR v = base THEN '{}'
              WHEN v < base THEN '{"color": "#73BF69"}' ELSE '{"color": "#F2495C"}' END $$;

-- Ảnh chụp số xe theo trạng thái mỗi 5 phút (biểu đồ "Cấu thành tổng số xe", quyết định 15/12): cùng logic bản đồ
-- (map_points tại mốc m), mỗi xe một trạng thái theo ưu tiên Mất kết nối > Trễ bất thường > Đứng yên > mức trễ; thêm số
-- tuyến đang bất thường (status = 'route_abnormal'). refresh_alerts gọi mỗi khi qua mốc 5 phút (stream và luồng tính bù);
-- tính lại một khoảng: SELECT record_status_snapshot(m) FROM generate_series(a, b, interval '5 minutes') m;
CREATE TABLE IF NOT EXISTS status_snapshot (ts timestamptz NOT NULL, status text NOT NULL, n integer NOT NULL,
                                            PRIMARY KEY (ts, status));
CREATE OR REPLACE FUNCTION record_status_snapshot(m timestamptz) RETURNS void LANGUAGE sql AS $$
  DELETE FROM status_snapshot WHERE ts = m OR ts < now() - INTERVAL '4 weeks';  -- giữ 4 tuần như dữ liệu chi tiết
  INSERT INTO status_snapshot
  SELECT m, CASE WHEN status = 'lost' THEN 'lost' WHEN abnormal THEN 'abnormal' WHEN stationary THEN 'stationary' ELSE status END,
         count(*)
  FROM map_points(m, m, array['__all'], array['__all'], array['__all']) GROUP BY 2
  UNION ALL
  SELECT m, 'route_abnormal', count(*) FROM alert a
  WHERE a.kind = 'route_abnormal' AND a.started_at <= m
    AND ((a.ended_at IS NULL AND a.updated_at > m - INTERVAL '5 minutes') OR a.ended_at >= m);
$$;
