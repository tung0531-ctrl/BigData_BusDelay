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

-- Giờ của màn hình trực tiếp = mốc "dữ liệu đã đủ" (stream_progress), chậm hơn bây giờ ~1–1,5 phút; lúc stream đang đuổi kịp thì
-- đứng lại ở mốc cuối đã đủ. Mốc cũ hơn 30 phút (stream tắt): dùng bây giờ, bản đồ trống như trước.
CREATE OR REPLACE FUNCTION data_clock() RETURNS timestamptz LANGUAGE sql STABLE AS $$
  SELECT coalesce((SELECT least(ready_ts, now()) FROM stream_progress WHERE id = 1 AND ready_ts > now() - INTERVAL '30 minutes'), now()) $$;

-- Câu cho khung "Chế độ xem" khi xem trực tiếp
CREATE OR REPLACE FUNCTION live_label() RETURNS text LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN ready_ts IS NULL THEN 'Trực tiếp · chưa có dữ liệu'
    WHEN ready_ts > now() - INTERVAL '3 minutes' THEN 'Trực tiếp · ' || to_char(ready_ts AT TIME ZONE 'America/New_York', 'DD/MM HH24:MI:SS')
    WHEN ready_ts > now() - INTERVAL '30 minutes' THEN 'Đang đuổi kịp · dữ liệu đủ tới ' || to_char(ready_ts AT TIME ZONE 'America/New_York', 'HH24:MI')
    ELSE 'Không có dữ liệu mới · đủ tới ' || to_char(ready_ts AT TIME ZONE 'America/New_York', 'DD/MM HH24:MI') END
  FROM (SELECT max(ready_ts) AS ready_ts FROM stream_progress) x $$;

-- Cửa sổ quan sát: t1 = giờ đang xem, t0 = 0h của ngày đang xem (giờ Boston), cho mọi số "trong ngày" (sửa 15/12: trước đó phát
-- lại chỉ cộng từ mốc bắt đầu phát, nên vừa chọn mốc là bảng trống). Mốc kết thúc tới/vượt data_clock = xem trực tiếp
-- (t1 = data_clock); ngược lại = phát lại (t1 = t_to = giờ đang phát, play_clock). t_from (mốc bắt đầu phát) không còn dùng để tính.
CREATE OR REPLACE FUNCTION view_window(t_from timestamptz, t_to timestamptz)
RETURNS TABLE (live boolean, t0 timestamptz, t1 timestamptz) LANGUAGE sql STABLE AS $$
  SELECT l, date_trunc('day', t AT TIME ZONE 'America/New_York') AT TIME ZONE 'America/New_York', t
  FROM (SELECT t_to >= c AS l, least(t_to, c) AS t FROM (SELECT data_clock() AS c) y) x $$;

-- Cuối ngày đang xem (giờ Boston), hoặc data_clock nếu là hôm nay: bảng theo khung giờ hiện mọi khung giờ có dữ liệu của ngày đó,
-- kể cả các giờ sau giờ đang phát.
CREATE OR REPLACE FUNCTION day_end(at timestamptz) RETURNS timestamptz LANGUAGE sql STABLE AS $$
  SELECT least(data_clock(), (date_trunc('day', at AT TIME ZONE 'America/New_York') + INTERVAL '1 day') AT TIME ZONE 'America/New_York'
                             - INTERVAL '1 microsecond') $$;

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
    AND s.scheduled_ts > at - INTERVAL '8 hours' AND NOT s.first_sight
  ORDER BY s.passed_ts DESC LIMIT 1 $$;

-- Trạng thái theo độ trễ thực tế; chuyến chưa qua trạm nào = Đúng giờ (quyết định 14/12: trục trặc đã có cảnh báo đứng
-- yên/mất kết nối), trừ chuyến không có trong lịch đang dùng (vd chuyến tăng cường) = Không rõ.
CREATE OR REPLACE FUNCTION passage_status(d integer, trip text) RETURNS text LANGUAGE sql STABLE AS $$
  SELECT CASE WHEN d IS NOT NULL THEN delay_status(d)
              WHEN EXISTS (SELECT 1 FROM trip_last_stop t WHERE t.trip_id = trip) THEN 'on_time'
              ELSE 'unknown' END $$;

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

-- ===== MỘT NGUỒN DUY NHẤT cho "xe nào đang chạy, trễ bao nhiêu, so với ai" tại thời điểm c (quyết định 15/12).
-- Cảnh báo (refresh_alerts), bản đồ, các bảng "Data cục bộ", bảng đối chiếu và biểu đồ cấu thành đều gọi fleet_at(c), nên
-- cùng một thời điểm thì mọi chỗ ra cùng con số và tự kiểm tra chéo được.
-- - Xe đang chạy: có vị trí trong 5 phút trước c (một xe một dòng, vị trí mới nhất).
-- - delay_sec: độ trễ THỰC TẾ ở trạm vừa qua của chuyến hiện tại; NULL = chưa qua trạm nào, KHÔNG tính vào trung bình.
-- - So sánh: từ 2 xe KHÁC cùng tuyến có số đo trở lên -> TB các xe đó (ref_kind 'others'); ít hơn -> mức thường lệ các năm
--   của tuyến, cùng giờ và loại ngày (baseline_cell, ref_kind 'usual'); không có cả hai -> không kết luận (NULL).
-- - is_late (trễ bất thường): trễ trên 10 phút VÀ hơn mức so sánh >= 15 phút.
-- - route_abnormal: >= 3 xe có số đo và TB tuyến hơn mức thường lệ >= 15 phút.
DROP FUNCTION IF EXISTS open_alerts_at(timestamptz);
DROP FUNCTION IF EXISTS fleet_at(timestamptz);
CREATE FUNCTION fleet_at(c timestamptz)
RETURNS TABLE (vehicle_id text, trip_id text, route_id text, lat double precision, lon double precision, ts timestamptz, up integer,
               delay_sec integer, stop_id text, passed_ts timestamptz, n_route integer, route_avg_sec double precision,
               n_other integer, other_avg_sec double precision, usual_sec double precision, ref_kind text,
               ref_sec double precision, is_late boolean, route_abnormal boolean)
LANGUAGE sql STABLE AS $$
WITH cur AS (SELECT DISTINCT ON (p.vehicle_id) p.vehicle_id, p.trip_id, p.route_id, p.lat, p.lon, p.ts,
                    -- trạm sắp tới: đang đỗ ở k -> k+1; đang tới k -> k
                    CASE WHEN p.current_status = 'STOPPED_AT' THEN p.current_stop_sequence + 1 ELSE p.current_stop_sequence END AS up
             FROM vehicle_position p WHERE p.ts > c - INTERVAL '5 minutes' AND p.ts <= c
             ORDER BY p.vehicle_id, p.ts DESC),
r AS (SELECT cur.*, d.delay_sec, d.stop_id, d.passed_ts,
             count(d.delay_sec) OVER rt AS n, sum(d.delay_sec) OVER rt AS s
      FROM cur LEFT JOIN LATERAL trip_passage(cur.trip_id, c) d ON true WINDOW rt AS (PARTITION BY cur.route_id)),
b AS MATERIALIZED (SELECT route_id, all_years_sec FROM baseline_cell
                   WHERE hour = extract(hour FROM c AT TIME ZONE 'America/New_York')
                     AND day_type = CASE WHEN extract(isodow FROM c AT TIME ZONE 'America/New_York') IN (6, 7)
                                         THEN 'cuối tuần' ELSE 'ngày thường' END),
o AS (SELECT r.*, b.all_years_sec AS usual, r.n - (r.delay_sec IS NOT NULL)::int AS no,
             (r.s - coalesce(r.delay_sec, 0))::float8 / nullif(r.n - (r.delay_sec IS NOT NULL)::int, 0) AS oavg
      FROM r LEFT JOIN b ON b.route_id = r.route_id),
k AS (SELECT o.*, CASE WHEN delay_sec IS NULL THEN NULL WHEN no >= 2 THEN 'others' WHEN usual IS NOT NULL THEN 'usual' END AS kind FROM o)
SELECT k.vehicle_id, k.trip_id, k.route_id, k.lat, k.lon, k.ts, k.up, k.delay_sec, k.stop_id, k.passed_ts,
       k.n::int, k.s::float8 / nullif(k.n, 0), k.no::int, k.oavg, k.usual, k.kind, x.ref,
       coalesce(k.delay_sec > 600 AND k.delay_sec - x.ref >= 900, false),
       coalesce(k.n >= 3 AND k.s::float8 / nullif(k.n, 0) - k.usual >= 900, false)
FROM k, LATERAL (SELECT CASE k.kind WHEN 'others' THEN k.oavg WHEN 'usual' THEN k.usual END AS ref) x
$$;

CREATE OR REPLACE FUNCTION phut(sec double precision) RETURNS numeric LANGUAGE sql IMMUTABLE AS $$
  SELECT round((sec / 60)::numeric, 1) $$;

-- Câu giải thích so sánh của một xe, dùng chung cho cảnh báo, khung thông tin trên bản đồ và bảng đối chiếu.
-- Chênh lệch = hiệu của hai số đã làm tròn đang hiện, để người xem tự trừ ra đúng số đó.
CREATE OR REPLACE FUNCTION compare_note(delay_sec integer, ref_kind text, n_other integer, ref_sec double precision)
RETURNS text LANGUAGE sql IMMUTABLE AS $$
  SELECT CASE WHEN delay_sec IS NULL THEN 'Chưa qua trạm nào của chuyến này: chưa có số đo, không tính vào TB tuyến'
    WHEN ref_kind = 'others' THEN format('Trễ %s phút; TB %s xe khác cùng tuyến %s phút; chênh %s phút',
                                         phut(delay_sec), n_other, phut(ref_sec), phut(delay_sec) - phut(ref_sec))
    WHEN ref_kind = 'usual' THEN format('Trễ %s phút; thường lệ của tuyến giờ này %s phút; chênh %s phút (so với thường lệ vì chỉ có %s xe khác có số đo)',
                                        phut(delay_sec), phut(ref_sec), phut(delay_sec) - phut(ref_sec), n_other)
    ELSE format('Trễ %s phút; không có xe khác hay số liệu các năm để so', phut(delay_sec)) END $$;

-- Cảnh báo đang mở tại c, đã XÁC NHẬN LẠI tại c: bảng alert cho biết sự việc kéo dài từ lúc nào, còn điều kiện và nội dung
-- tính lại tại c. Trễ bất thường chỉ hiện từ khi đã kéo dài 3 phút (started_at ghi lùi về lúc bắt đầu): trực tiếp và phát
-- lại cùng một thời điểm ra cùng kết quả. Cảnh báo chờ đóng (điều kiện đã hết, bảng alert đợi 2 phút) không hiện nữa, để số trên màn hình luôn khớp.
CREATE FUNCTION open_alerts_at(c timestamptz)
RETURNS TABLE (kind text, subject text, route_id text, vehicle_id text, trip_id text, started_at timestamptz, detail text)
LANGUAGE sql STABLE AS $$
-- updated_at = lần cuối điều kiện còn đúng, cũng là ended_at khi đóng: trước và sau khi đóng đều ra cùng kết quả
WITH a AS (SELECT * FROM alert x WHERE x.started_at <= c AND coalesce(x.ended_at, x.updated_at) >= c),
f AS MATERIALIZED (SELECT * FROM fleet_at(c))
SELECT a.kind, a.subject, f.route_id, f.vehicle_id, f.trip_id, a.started_at,
       compare_note(f.delay_sec, f.ref_kind, f.n_other, f.ref_sec)
FROM a JOIN f ON f.vehicle_id = a.subject WHERE a.kind = 'vehicle_late' AND f.is_late AND a.started_at <= c - INTERVAL '3 minutes'
UNION ALL
SELECT a.kind, a.subject, a.subject, NULL, NULL, a.started_at,
       format('TB %s xe có số đo trễ %s phút; thường lệ giờ này %s phút; chênh %s phút',
              r.n, phut(r.av), phut(r.us), phut(r.av) - phut(r.us))
FROM a JOIN (SELECT f.route_id, max(f.n_route) AS n, max(f.route_avg_sec) AS av, max(f.usual_sec) AS us
             FROM f WHERE f.route_abnormal GROUP BY 1) r ON r.route_id = a.subject
WHERE a.kind = 'route_abnormal'
UNION ALL
SELECT a.kind, a.subject, f.route_id, f.vehicle_id, f.trip_id, a.started_at,
       format('Di chuyển %s m trong 10 phút, đang ở trạm thứ %s', round(e.m::numeric), e.seq)
FROM a JOIN f ON f.vehicle_id = a.subject,
LATERAL (SELECT sqrt(power((max(p.lat) - min(p.lat)) * 111320, 2)
                     + power((max(p.lon) - min(p.lon)) * 111320 * cos(radians(avg(p.lat))), 2)) AS m, max(p.current_stop_sequence) AS seq
         FROM vehicle_position p WHERE p.vehicle_id = a.subject AND p.ts > c - INTERVAL '10 minutes' AND p.ts <= c) e
WHERE a.kind = 'stationary' AND e.m < 50
UNION ALL
SELECT a.kind, a.subject, l.route_id, a.subject, l.trip_id, a.started_at,
       format('Không có vị trí mới %s phút, lần cuối ở trạm thứ %s', round(extract(epoch FROM c - l.ts) / 60), l.current_stop_sequence)
FROM a, LATERAL (SELECT p.route_id, p.trip_id, p.ts, p.current_stop_sequence FROM vehicle_position p
                 WHERE p.vehicle_id = a.subject AND p.ts > c - INTERVAL '70 minutes' AND p.ts <= c ORDER BY p.ts DESC LIMIT 1) l
WHERE a.kind = 'signal_lost' AND l.ts <= c - INTERVAL '5 minutes'
$$;

-- Điểm trên bản đồ: ảnh chụp tại thời điểm c = giờ đang xem (trực tiếp: bây giờ; phát lại: giờ đang phát). Mỗi xe một
-- điểm (fleet_at): vị trí mới nhất trong 5 phút trước c; xe đang mất tín hiệu ở vị trí cuối đã biết. Cờ: open_alerts_at(c).
-- note: câu so sánh với các xe cùng tuyến (compare_note) để kiểm tra chéo.
-- Độ trễ/màu: THỰC TẾ (trip_passage). Dự đoán (delay_event) chỉ để hiện trạm kế tiếp + giờ dự kiến: bản tin mới nhất
-- trước thời điểm của vị trí xe, và chỉ khi trạm dự đoán chưa bị xe đi qua (trạm sắp tới: đang tới k -> k; đang đỗ k -> k+1;
-- sửa 15/12: trước đó hay hiện trạm xe đã qua và "0 phút").
DROP FUNCTION IF EXISTS map_flags(text, timestamptz, timestamptz, text[], text[], text[]);
DROP FUNCTION IF EXISTS map_points(timestamptz, timestamptz, text[], text[], text[]);
DROP FUNCTION IF EXISTS map_points_at(timestamptz, text[], text[], text[]);
-- map_points_at: tại ĐÚNG giờ at_c (ảnh chụp 5 phút dùng); map_points: tại giờ màn hình đang xem (view_window).
CREATE FUNCTION map_points_at(at_c timestamptz, routes text[], vehicles text[], statuses text[])
RETURNS TABLE (ts timestamptz, lat double precision, lon double precision, vehicle_id text, route_id text,
               delay_min numeric, status text, abnormal boolean, stationary boolean,
               passed_stop text, passed_at timestamptz, next_stop text, next_eta timestamptz, at_ts timestamptz, note text)
LANGUAGE sql STABLE AS $$
WITH w AS (SELECT at_c AS c),
act AS MATERIALIZED (SELECT a.vehicle_id, a.kind FROM w, open_alerts_at(w.c) a WHERE a.vehicle_id IS NOT NULL),
cur AS MATERIALIZED (SELECT f.* FROM w, fleet_at(w.c) f),
lost AS (SELECT DISTINCT ON (p.vehicle_id) p.vehicle_id, p.trip_id, p.route_id, p.lat, p.lon, p.ts
         FROM w, vehicle_position p JOIN act a ON a.vehicle_id = p.vehicle_id AND a.kind = 'signal_lost'
         WHERE p.ts > w.c - INTERVAL '70 minutes' AND p.ts <= w.c AND p.vehicle_id NOT IN (SELECT vehicle_id FROM cur)
         ORDER BY p.vehicle_id, p.ts DESC),
pts AS (
  -- chuyến chưa qua trạm nào: có trong lịch đang nạp (trip_last_stop) = Đúng giờ; không có = Không rõ khi lịch đó còn phủ
  -- giờ đang xem (trực tiếp hoặc trong 1 ngày qua); ngày cũ hơn không còn lịch để so nên coi là Đúng giờ
  SELECT c.ts, c.lat, c.lon, c.vehicle_id, c.route_id, c.delay_sec,
         CASE WHEN c.delay_sec IS NOT NULL OR w.c > now() - INTERVAL '1 day' THEN passage_status(c.delay_sec, c.trip_id)
              WHEN c.trip_id IS NOT NULL THEN 'on_time' ELSE 'unknown' END AS status,
         c.stop_id AS passed_stop, c.passed_ts AS passed_at, n.stop_id AS next_stop, n.predicted_ts AS next_eta,
         compare_note(c.delay_sec, c.ref_kind, c.n_other, c.ref_sec) AS note
  FROM w, cur c
  LEFT JOIN LATERAL (SELECT e.stop_id, e.predicted_ts FROM (
                       SELECT e.stop_id, e.predicted_ts, e.stop_sequence FROM delay_event e
                       WHERE e.trip_id = c.trip_id AND e.ts <= c.ts AND e.ts > c.ts - INTERVAL '10 minutes'
                       ORDER BY e.ts DESC LIMIT 1) e
                     WHERE e.stop_sequence >= c.up) n ON true
  UNION ALL
  SELECT l.ts, l.lat, l.lon, l.vehicle_id, l.route_id, NULL, 'lost', NULL, NULL, NULL, NULL,
         'Đang mất kết nối: không tính vào TB tuyến' FROM lost l),
flagged AS (
  SELECT p.*,
         p.status <> 'lost' AND EXISTS (SELECT 1 FROM act a WHERE a.vehicle_id = p.vehicle_id AND a.kind = 'vehicle_late') AS abnormal,
         p.status <> 'lost' AND EXISTS (SELECT 1 FROM act a WHERE a.vehicle_id = p.vehicle_id AND a.kind = 'stationary') AS stationary
  FROM pts p WHERE pick(routes, p.route_id) AND pick(vehicles, p.vehicle_id))
SELECT f.ts, f.lat, f.lon, f.vehicle_id, f.route_id, round(f.delay_sec / 60.0, 1), f.status, f.abnormal, f.stationary,
       coalesce(sp.stop_name, f.passed_stop), f.passed_at, coalesce(sn.stop_name, f.next_stop), f.next_eta, w.c, f.note
FROM w, flagged f
LEFT JOIN gtfs_stop sp ON sp.stop_id = f.passed_stop
LEFT JOIN gtfs_stop sn ON sn.stop_id = f.next_stop
WHERE status_match(statuses, f.status, f.abnormal, f.stationary)
$$;
CREATE FUNCTION map_points(t_from timestamptz, t_to timestamptz, routes text[], vehicles text[], statuses text[])
RETURNS TABLE (ts timestamptz, lat double precision, lon double precision, vehicle_id text, route_id text,
               delay_min numeric, status text, abnormal boolean, stationary boolean,
               passed_stop text, passed_at timestamptz, next_stop text, next_eta timestamptz, at_ts timestamptz, note text)
LANGUAGE sql STABLE AS $$
  SELECT m.* FROM view_window(t_from, t_to) w, map_points_at(w.t1, routes, vehicles, statuses) m $$;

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
    AND e.vehicle_id IS NOT NULL AND NOT e.first_sight AND pick(routes, e.route_id) AND pick(vehicles, e.vehicle_id)
    AND ('__all' = ANY(statuses) OR status_match(statuses, delay_status(e.delay_sec),
         'abnormal' = ANY(statuses) AND had_alert(e.vehicle_id, 'vehicle_late', e.passed_ts),
         'stationary' = ANY(statuses) AND had_alert(e.vehicle_id, 'stationary', e.passed_ts)))
$$;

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
         a.detail
  FROM map_points(t_from, t_to, routes, vehicles, statuses) m
  JOIN (SELECT o.* FROM view_window(t_from, t_to) w, open_alerts_at(w.t1) o) a ON a.vehicle_id = m.vehicle_id AND a.kind = k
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
  FROM map_points_at(m, array['__all'], array['__all'], array['__all']) GROUP BY 2
  UNION ALL
  SELECT m, 'route_abnormal', count(*) FROM open_alerts_at(m) a WHERE a.kind = 'route_abnormal'
  HAVING EXISTS (SELECT 1 FROM vehicle_position p WHERE p.ts > m - INTERVAL '5 minutes' AND p.ts <= m);  -- không có dữ liệu: để trống
$$;

-- Lịch sử hành trình một xe (khung "Chi tiết xe", 15/12): các trạm đã qua từ 0h của ngày đang xem tới giờ đang xem, mới nhất trước.
-- Bến cuối: MBTA không bao giờ báo xe đã tới (đo 15/12: 0/5.159 chuyến), nên thêm một dòng ước tính từ tọa độ = lúc xe bắt đầu nằm
-- trong 100 m quanh vị trí cuối cùng của chuyến, khi chuyến đã xong (xe sang chuyến khác, hoặc im lặng hơn 5 phút). Chỉ để xem.
-- first_sight (lần đầu thấy lại xe sau khi mất dữ liệu): vẫn liệt kê nhưng không ghi độ trễ, vì không rõ xe qua trạm lúc nào.
CREATE OR REPLACE FUNCTION vehicle_journey(v text, t_from timestamptz, t_to timestamptz)
RETURNS TABLE (trip_id text, trip_label text, route_id text, stop_name text, note text, lich text, qua text, delay_min numeric, status text)
LANGUAGE sql STABLE AS $$
  WITH p AS (SELECT s.*, t.last_stop_sequence AS last, min(s.passed_ts) OVER (PARTITION BY s.trip_id) AS a,
                    max(s.passed_ts) OVER (PARTITION BY s.trip_id) AS b
             FROM view_window(t_from, t_to) w, stop_passage s LEFT JOIN trip_terminal t USING (trip_id)
             WHERE v <> '' AND s.vehicle_id = v AND s.passed_ts BETWEEN w.t0 AND w.t1
               AND s.scheduled_ts BETWEEN w.t0 - INTERVAL '6 hours' AND w.t1 + INTERVAL '6 hours'),
  pos AS (SELECT q.trip_id, q.ts, q.lat, q.lon, q.current_stop_sequence AS seq FROM view_window(t_from, t_to) w, vehicle_position q
          WHERE v <> '' AND q.vehicle_id = v AND q.ts BETWEEN w.t0 AND w.t1),
  fin AS (SELECT DISTINCT ON (trip_id) trip_id, ts, lat, lon, seq FROM pos ORDER BY trip_id, ts DESC),
  done AS (SELECT f.*, t.stop_id, t.arrival_sec FROM fin f JOIN trip_terminal t ON t.trip_id = f.trip_id AND t.last_stop_sequence = f.seq
           WHERE f.ts < (SELECT max(ts) FROM pos) OR f.ts < (SELECT t1 FROM view_window(t_from, t_to)) - INTERVAL '5 minutes'),
  term AS (SELECT d.trip_id, d.stop_id, d.arrival_sec, min(q.ts) AS ts FROM done d JOIN pos q ON q.trip_id = d.trip_id AND q.seq = d.seq
             AND power((q.lat - d.lat) * 111320, 2) + power((q.lon - d.lon) * 111320 * cos(radians(d.lat)), 2) < 10000
           GROUP BY 1, 2, 3),
  trips AS (SELECT DISTINCT p.trip_id, p.route_id, p.a, greatest(p.b, term.ts) AS b FROM p LEFT JOIN term USING (trip_id)),
  x AS (SELECT p.trip_id, p.stop_id, p.passed_ts AS ts, p.stop_sequence AS seq, p.last, p.first_sight, p.delay_sec,
               to_char(p.scheduled_ts AT TIME ZONE 'America/New_York', 'HH24:MI') AS lich, false AS est FROM p
        UNION ALL
        SELECT term.trip_id, term.stop_id, term.ts, 99999, 99999, false, NULL,
               to_char(INTERVAL '1 second' * (term.arrival_sec % 86400), 'HH24:MI'), true
        FROM term WHERE NOT EXISTS (SELECT 1 FROM p WHERE p.trip_id = term.trip_id AND p.stop_sequence = p.last))
  SELECT x.trip_id, format('Chuyến %s · tuyến %s · %s–%s', x.trip_id, r.route_id, to_char(r.a AT TIME ZONE 'America/New_York', 'HH24:MI'),
                           to_char(r.b AT TIME ZONE 'America/New_York', 'HH24:MI')),
         r.route_id, coalesce(g.stop_name, x.stop_id),
         nullif(concat_ws(' · ', CASE WHEN x.seq = 1 THEN 'Bến đầu' WHEN x.seq = x.last THEN 'Bến cuối' END,
                          CASE WHEN x.est THEN 'giờ tới ước tính từ tọa độ' WHEN x.first_sight THEN 'không rõ đúng lúc qua (vừa thấy lại xe)' END), ''),
         x.lich, CASE WHEN x.est THEN '~' || to_char(x.ts AT TIME ZONE 'America/New_York', 'HH24:MI')
                      ELSE to_char(x.ts AT TIME ZONE 'America/New_York', 'HH24:MI:SS') END,
         CASE WHEN NOT x.first_sight THEN phut(x.delay_sec) END, CASE WHEN NOT x.first_sight AND NOT x.est THEN status_label(delay_status(x.delay_sec)) END
  FROM x JOIN trips r USING (trip_id) LEFT JOIN gtfs_stop g ON g.stop_id = x.stop_id ORDER BY r.b DESC, x.trip_id, x.seq DESC $$;

-- Thay đổi trạng thái của xe trong cùng khoảng đó, mới nhất trước: đổi mức trễ khi qua trạm, và các cảnh báo (từ lúc – tới lúc).
CREATE OR REPLACE FUNCTION vehicle_events(v text, t_from timestamptz, t_to timestamptz)
RETURNS TABLE (luc text, trang_thai text, chi_tiet text) LANGUAGE sql STABLE AS $$
  WITH w AS MATERIALIZED (SELECT * FROM view_window(t_from, t_to)),
  p AS (SELECT s.passed_ts AS ts, delay_status(s.delay_sec) AS st, lag(delay_status(s.delay_sec)) OVER (ORDER BY s.passed_ts, s.stop_sequence) AS truoc,
               s.delay_sec, coalesce(g.stop_name, s.stop_id) AS stop
        FROM w, stop_passage s LEFT JOIN gtfs_stop g USING (stop_id)
        WHERE v <> '' AND s.vehicle_id = v AND NOT s.first_sight AND s.passed_ts BETWEEN w.t0 AND w.t1
          AND s.scheduled_ts BETWEEN w.t0 - INTERVAL '6 hours' AND w.t1 + INTERVAL '6 hours'),
  e AS (
    SELECT ts, NULL::timestamptz AS den, status_label(st) AS ten,
           format('%s tại %s, trễ %s phút', CASE WHEN truoc IS NULL THEN 'Lượt đầu trong ngày' ELSE 'Trước đó: ' || status_label(truoc) || '. Đổi' END,
                  stop, phut(delay_sec)) AS ct, false AS mo
    FROM p WHERE truoc IS DISTINCT FROM st
    UNION ALL
    SELECT a.started_at, CASE WHEN a.ended_at <= w.t1 THEN a.ended_at END,
           CASE a.kind WHEN 'vehicle_late' THEN 'Trễ bất thường' WHEN 'stationary' THEN 'Đứng yên' ELSE 'Mất kết nối' END,
           CASE WHEN coalesce(a.ended_at, a.updated_at) <= w.t1 THEN a.detail END, coalesce(a.ended_at, 'infinity') > w.t1
    FROM w, alert a WHERE v <> '' AND a.vehicle_id = v AND a.started_at BETWEEN w.t0 AND w.t1)
  SELECT to_char(ts AT TIME ZONE 'America/New_York', 'HH24:MI') || CASE WHEN den IS NOT NULL THEN '–' || to_char(den AT TIME ZONE 'America/New_York', 'HH24:MI')
                                                                       WHEN mo THEN ' – nay' ELSE '' END, ten, ct
  FROM e ORDER BY ts DESC $$;
