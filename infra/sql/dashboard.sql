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
-- (giờ Boston). Ngược lại = xem lại trong khoảng [t_from, t_to].
CREATE OR REPLACE FUNCTION view_window(t_from timestamptz, t_to timestamptz)
RETURNS TABLE (live boolean, t0 timestamptz, t1 timestamptz) LANGUAGE sql STABLE AS $$
  SELECT l,
         CASE WHEN l THEN date_trunc('day', now() AT TIME ZONE 'America/New_York') AT TIME ZONE 'America/New_York' ELSE t_from END,
         CASE WHEN l THEN now() ELSE t_to END
  FROM (SELECT t_to > now() - INTERVAL '1 minute' AS l) x $$;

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

-- Điểm trên bản đồ. Trực tiếp: mỗi xe một điểm (vị trí mới nhất trong 5 phút; xe mất tín hiệu ở vị trí cuối đã biết).
-- Xem lại: vệt đường đi, mỗi xe tối đa ~60 điểm trong khoảng (lấy mẫu đều, ít nhất 30 giây/điểm), trạng thái tại
-- từng thời điểm. (Mọi xe trong 1 giờ: ~20 nghìn điểm; nhiều hơn thì trình duyệt vẽ chậm.)
-- Độ trễ/màu: THỰC TẾ (trip_passage). Dự đoán (delay_event) chỉ để hiện trạm kế tiếp + giờ dự kiến khi xem trực tiếp.
DROP FUNCTION IF EXISTS map_points(timestamptz, timestamptz, text[], text[], text[]);
CREATE FUNCTION map_points(t_from timestamptz, t_to timestamptz, routes text[], vehicles text[], statuses text[])
RETURNS TABLE (ts timestamptz, lat double precision, lon double precision, vehicle_id text, route_id text,
               delay_min numeric, status text, abnormal boolean, stationary boolean,
               passed_stop text, passed_at timestamptz, next_stop text, next_eta timestamptz)
LANGUAGE sql STABLE AS $$
WITH w AS (SELECT * FROM view_window(t_from, t_to)),
-- ---- trực tiếp
cur AS (SELECT DISTINCT ON (p.vehicle_id) p.vehicle_id, p.trip_id, p.route_id, p.lat, p.lon, p.ts
        FROM vehicle_position p, w WHERE w.live AND p.ts > now() - INTERVAL '5 minutes'
        ORDER BY p.vehicle_id, p.ts DESC),
open_a AS (SELECT a.vehicle_id, a.kind FROM alert a, w
           WHERE w.live AND a.ended_at IS NULL AND a.updated_at > now() - INTERVAL '5 minutes' AND a.vehicle_id IS NOT NULL),
lost AS (SELECT DISTINCT ON (p.vehicle_id) p.vehicle_id, p.trip_id, p.route_id, p.lat, p.lon, p.ts
         FROM vehicle_position p JOIN open_a a ON a.vehicle_id = p.vehicle_id AND a.kind = 'signal_lost'
         WHERE p.ts > now() - INTERVAL '70 minutes' AND p.vehicle_id NOT IN (SELECT vehicle_id FROM cur)
         ORDER BY p.vehicle_id, p.ts DESC),
live_pts AS (
  SELECT c.ts, c.lat, c.lon, c.vehicle_id, c.route_id, d.delay_sec, passage_status(d.delay_sec, c.trip_id) AS status,
         d.stop_id AS passed_stop, d.passed_ts AS passed_at, n.stop_id AS next_stop, n.predicted_ts AS next_eta
  FROM cur c
  LEFT JOIN LATERAL trip_passage(c.trip_id, c.ts) d ON true
  LEFT JOIN LATERAL (SELECT e.stop_id, e.predicted_ts FROM delay_event e
                     WHERE e.trip_id = c.trip_id AND e.ts > now() - INTERVAL '10 minutes'
                     ORDER BY e.ts DESC LIMIT 1) n ON true
  UNION ALL
  SELECT l.ts, l.lat, l.lon, l.vehicle_id, l.route_id, NULL, 'lost', NULL, NULL, NULL, NULL FROM lost l),
-- ---- xem lại
rng AS (SELECT DISTINCT ON (p.vehicle_id, time_bucket(greatest(INTERVAL '30 seconds', (w.t1 - w.t0) / 60), p.ts))
               p.vehicle_id, p.trip_id, p.route_id, p.lat, p.lon, p.ts
        FROM vehicle_position p, w
        WHERE NOT w.live AND p.ts BETWEEN w.t0 AND w.t1 AND pick(routes, p.route_id) AND pick(vehicles, p.vehicle_id)
        ORDER BY p.vehicle_id, time_bucket(greatest(INTERVAL '30 seconds', (w.t1 - w.t0) / 60), p.ts), p.ts DESC),
rng_pts AS (
  SELECT r.ts, r.lat, r.lon, r.vehicle_id, r.route_id, d.delay_sec,
         CASE WHEN d.delay_sec IS NOT NULL THEN delay_status(d.delay_sec)
              WHEN r.trip_id IS NOT NULL THEN 'on_time' ELSE 'unknown' END AS status,
         d.stop_id, d.passed_ts, NULL::text, NULL::timestamptz
  FROM rng r LEFT JOIN LATERAL trip_passage(r.trip_id, r.ts) d ON true
  UNION ALL  -- nơi xe mất tín hiệu: vị trí cuối trước khi mất
  SELECT p.ts, p.lat, p.lon, a.vehicle_id, a.route_id, NULL, 'lost', NULL, NULL, NULL, NULL
  FROM w, alert a CROSS JOIN LATERAL (SELECT q.ts, q.lat, q.lon FROM vehicle_position q
                                       WHERE q.vehicle_id = a.vehicle_id AND q.ts <= a.started_at
                                         AND q.ts > a.started_at - INTERVAL '70 minutes'
                                       ORDER BY q.ts DESC LIMIT 1) p
  WHERE NOT w.live AND a.kind = 'signal_lost' AND a.started_at BETWEEN w.t0 AND w.t1
    AND pick(routes, a.route_id) AND pick(vehicles, a.vehicle_id)),
pts AS (
  SELECT x.*, (SELECT w.live FROM w) AS live FROM live_pts x
  UNION ALL SELECT y.*, false FROM rng_pts y),
flagged AS (
  SELECT p.*,
         p.status <> 'lost' AND CASE WHEN p.live THEN EXISTS (SELECT 1 FROM open_a a WHERE a.vehicle_id = p.vehicle_id AND a.kind = 'vehicle_late')
                                     ELSE had_alert(p.vehicle_id, 'vehicle_late', p.ts) END AS abnormal,
         p.status <> 'lost' AND CASE WHEN p.live THEN EXISTS (SELECT 1 FROM open_a a WHERE a.vehicle_id = p.vehicle_id AND a.kind = 'stationary')
                                     ELSE had_alert(p.vehicle_id, 'stationary', p.ts) END AS stationary
  FROM pts p WHERE pick(routes, p.route_id) AND pick(vehicles, p.vehicle_id))
SELECT f.ts, f.lat, f.lon, f.vehicle_id, f.route_id, round(f.delay_sec / 60.0, 1), f.status, f.abnormal, f.stationary,
       coalesce(sp.stop_name, f.passed_stop), f.passed_at, coalesce(sn.stop_name, f.next_stop), f.next_eta
FROM flagged f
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

-- Biểu tượng ❗ trên bản đồ: kind = vehicle_late (trễ bất thường, đỏ) hoặc stationary (đứng yên, vàng).
-- Trực tiếp: xe đang hiện trên bản đồ có cờ. Xem lại: mỗi cảnh báo trong khoảng một biểu tượng, tại vị trí lúc bắt đầu.
CREATE OR REPLACE FUNCTION map_flags(k text, t_from timestamptz, t_to timestamptz, routes text[], vehicles text[], statuses text[])
RETURNS TABLE (lat double precision, lon double precision, vehicle_id text, route_id text, alert text, detail text)
LANGUAGE sql STABLE AS $$
  WITH w AS (SELECT * FROM view_window(t_from, t_to))
  SELECT m.lat, m.lon, m.vehicle_id, m.route_id, status_label(CASE k WHEN 'vehicle_late' THEN 'abnormal' ELSE k END), a.detail
  FROM w, map_points(t_from, t_to, routes, vehicles, statuses) m
  LEFT JOIN alert a ON a.vehicle_id = m.vehicle_id AND a.kind = k AND a.ended_at IS NULL
  WHERE w.live AND CASE k WHEN 'vehicle_late' THEN m.abnormal ELSE m.stationary END
  UNION ALL
  SELECT p.lat, p.lon, a.vehicle_id, a.route_id, status_label(CASE k WHEN 'vehicle_late' THEN 'abnormal' ELSE k END), a.detail
  FROM w, alert a CROSS JOIN LATERAL (SELECT q.lat, q.lon FROM vehicle_position q
                                       WHERE q.vehicle_id = a.vehicle_id AND q.ts <= greatest(a.started_at, w.t0)
                                         AND q.ts > greatest(a.started_at, w.t0) - INTERVAL '10 minutes'
                                       ORDER BY q.ts DESC LIMIT 1) p
  WHERE NOT w.live AND a.kind = k AND a.started_at <= w.t1 AND coalesce(a.ended_at, a.updated_at) >= w.t0
    AND pick(routes, a.route_id) AND pick(vehicles, a.vehicle_id)
    AND ('__all' = ANY(statuses) OR (CASE k WHEN 'vehicle_late' THEN 'abnormal' ELSE k END) = ANY(statuses))
$$;
