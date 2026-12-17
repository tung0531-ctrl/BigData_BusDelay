-- Kiểm tra chéo: tính lại ĐỘC LẬP từ các bảng gốc (vehicle_position, stop_passage, report_route_hour_year), không dùng
-- fleet_at / open_alerts_at, rồi so với những gì bản đồ, cảnh báo và biểu đồ cấu thành đang hiện. Chỉ đọc, không ghi gì.
-- Chạy: sh infra/sql/check_consistency.sh [số giờ gần nhất có dữ liệu, mặc định 24]. Mọi dòng phải ra 0 ở cột "lech".
\set QUIET on
SET client_min_messages = warning;
CREATE TEMP TABLE marks AS
SELECT ts AS m FROM (SELECT DISTINCT ts FROM status_snapshot) s
WHERE ts > (SELECT max(ts) FROM status_snapshot) - make_interval(hours => :hours) ORDER BY 1;

-- 1. Tính lại từng xe tại từng mốc, viết theo cách khác: join + xếp hạng, không dùng hàm của dashboard
CREATE TEMP TABLE veh AS
SELECT * FROM (
  SELECT k.m, p.vehicle_id, p.trip_id, p.route_id, row_number() OVER (PARTITION BY k.m, p.vehicle_id ORDER BY p.ts DESC) AS rn
  FROM marks k JOIN vehicle_position p ON p.ts > k.m - INTERVAL '5 minutes' AND p.ts <= k.m) x WHERE rn = 1;
CREATE INDEX ON veh (trip_id);
ANALYZE veh;
CREATE TEMP TABLE dly AS
SELECT v.m, v.vehicle_id, v.route_id, d.delay_sec FROM veh v LEFT JOIN (
  SELECT v2.m, v2.vehicle_id, s.delay_sec, row_number() OVER (PARTITION BY v2.m, v2.vehicle_id ORDER BY s.passed_ts DESC, s.stop_sequence DESC) AS rn
  FROM veh v2 JOIN stop_passage s ON s.trip_id = v2.trip_id AND s.passed_ts <= v2.m AND s.passed_ts > v2.m - INTERVAL '3 hours'
       AND s.scheduled_ts > v2.m - INTERVAL '8 hours' AND NOT s.first_sight) d ON d.m = v.m AND d.vehicle_id = v.vehicle_id AND d.rn = 1;
CREATE INDEX ON dly (m, route_id);
ANALYZE dly;
CREATE TEMP TABLE usual AS
SELECT route_id, day_type, hour, sum(n * avg_delay_sec) / sum(n) AS u FROM report_route_hour_year GROUP BY 1, 2, 3;
CREATE TEMP TABLE usual_day AS
SELECT route_id, day_type, sum(n * avg_delay_sec) / sum(n) AS u FROM report_route_hour_year GROUP BY 1, 2;
CREATE TEMP TABLE indep AS
SELECT a.m, a.vehicle_id, a.route_id, a.delay_sec, o.n_other, o.avg_other, coalesce(u.u, ud.u) AS usual,
       a.delay_sec - CASE WHEN o.n_other >= 2 THEN o.avg_other ELSE coalesce(u.u, ud.u) END AS diff
FROM (SELECT *, CASE WHEN extract(isodow FROM m AT TIME ZONE 'America/New_York') >= 6 THEN 'cuối tuần' ELSE 'ngày thường' END AS dt,
             extract(hour FROM m AT TIME ZONE 'America/New_York')::int AS hr FROM dly) a
JOIN LATERAL (SELECT count(b.delay_sec) AS n_other, avg(b.delay_sec) AS avg_other FROM dly b
              WHERE b.m = a.m AND b.route_id = a.route_id AND b.vehicle_id <> a.vehicle_id) o ON true
LEFT JOIN usual u ON u.route_id = a.route_id AND u.day_type = a.dt AND u.hour = a.hr
LEFT JOIN usual_day ud ON ud.route_id = a.route_id AND ud.day_type = a.dt;
CREATE INDEX ON indep (m, vehicle_id);
ANALYZE indep;

-- 2. Những gì màn hình hiện tại các mốc đó
CREATE TEMP TABLE shown AS
SELECT k.m, p.vehicle_id, p.route_id, p.delay_min, p.status, p.abnormal, p.stationary
FROM marks k, LATERAL map_points(k.m, k.m, array['__all'], array['__all'], array['__all']) p;
CREATE TEMP TABLE al AS SELECT k.m, o.* FROM marks k, LATERAL open_alerts_at(k.m) o;
CREATE INDEX ON shown (m, vehicle_id);
ANALYZE shown; ANALYZE al;
-- 3. Xe đủ điều kiện (tính lại) ở 2 mốc liền nhau, rồi xem từng phút ở giữa có lúc nào hụt điều kiện không
CREATE TEMP TABLE pairs AS
SELECT i.m, i.vehicle_id FROM indep i JOIN indep j ON j.vehicle_id = i.vehicle_id AND j.m = i.m - INTERVAL '5 minutes'
WHERE i.delay_sec > 600 AND i.diff >= 900.5 AND j.delay_sec > 600 AND j.diff >= 900.5;
CREATE TEMP TABLE mins AS
SELECT t, f.vehicle_id FROM (SELECT DISTINCT m - make_interval(mins => g) AS t FROM pairs, generate_series(1, 4) g) x, LATERAL fleet_at(x.t) f
WHERE f.is_late;
ANALYZE mins;

\set QUIET off
\pset footer off
SELECT * FROM (
SELECT 1 AS "#", 'Số xe và độ trễ từng xe trên bản đồ = tính lại từ bảng gốc' AS "kiểm tra", count(*) AS "số so",
       count(*) FILTER (WHERE s.vehicle_id IS NULL OR i.vehicle_id IS NULL OR s.route_id IS DISTINCT FROM i.route_id
                        OR s.delay_min IS DISTINCT FROM round(i.delay_sec / 60.0, 1)) AS "lech"
FROM (SELECT * FROM shown WHERE status <> 'lost') s FULL JOIN indep i USING (m, vehicle_id)
UNION ALL
SELECT 2, 'Xe bị gắn "Trễ bất thường" đúng là trễ > 10 phút và chênh >= 15 phút', count(*),
       count(*) FILTER (WHERE NOT coalesce(i.delay_sec > 600 AND i.diff >= 899.5, false))
FROM shown s LEFT JOIN indep i USING (m, vehicle_id) WHERE s.abnormal
UNION ALL
SELECT 3, 'Không bỏ sót: xe đủ điều kiện ở 2 mốc liền nhau (>= 5 phút) thì phải được gắn cờ', count(*),
       count(*) FILTER (WHERE NOT coalesce(s.abnormal, false))
FROM pairs i LEFT JOIN shown s ON s.m = i.m AND s.vehicle_id = i.vehicle_id
WHERE (SELECT count(*) FROM mins q WHERE q.vehicle_id = i.vehicle_id AND q.t >= i.m - INTERVAL '4 minutes' AND q.t < i.m) = 4
  -- còn đủ điều kiện sau mốc 30 giây: cảnh báo đánh giá mỗi ~20 giây, mốc rơi vào giữa hai lần ngay lúc hết điều kiện thì không tính
  AND EXISTS (SELECT 1 FROM fleet_at(i.m + INTERVAL '30 seconds') f WHERE f.vehicle_id = i.vehicle_id AND f.is_late)
UNION ALL
SELECT 4, 'Bảng cảnh báo và dấu ! trên bản đồ là cùng danh sách xe', count(*), count(*) FILTER (WHERE a.subject IS NULL OR s.vehicle_id IS NULL)
FROM (SELECT m, subject, kind FROM al WHERE kind IN ('vehicle_late', 'stationary', 'signal_lost')) a
FULL JOIN (SELECT m, vehicle_id, 'vehicle_late' AS kind FROM shown WHERE abnormal UNION ALL SELECT m, vehicle_id, 'stationary' FROM shown WHERE stationary
           UNION ALL SELECT m, vehicle_id, 'signal_lost' FROM shown WHERE status = 'lost') s
  ON s.m = a.m AND s.vehicle_id = a.subject AND s.kind = a.kind
UNION ALL
SELECT 5, 'Tuyến bất thường = tuyến có >= 3 xe đo được, TB hơn thường lệ >= 15 phút', count(*), count(*) FILTER (WHERE a.subject IS NULL OR r.route_id IS NULL)
FROM (SELECT m, subject FROM al WHERE kind = 'route_abnormal') a
FULL JOIN (SELECT m, route_id FROM indep GROUP BY 1, 2 HAVING count(delay_sec) >= 3 AND avg(delay_sec) - max(usual) >= 900) r
  ON r.m = a.m AND r.route_id = a.subject
UNION ALL
SELECT 6, 'Biểu đồ cấu thành: tổng các trạng thái = số xe trên bản đồ', count(*), count(*) FILTER (WHERE x.n IS DISTINCT FROM y.n)
FROM (SELECT ts AS m, sum(n) AS n FROM status_snapshot WHERE status <> 'route_abnormal' AND ts IN (SELECT m FROM marks) GROUP BY 1) x
FULL JOIN (SELECT m, count(*) AS n FROM shown GROUP BY 1) y USING (m)
UNION ALL
SELECT 7, 'Biểu đồ cấu thành: số xe trễ bất thường = số dấu ! đỏ trên bản đồ', count(*), count(*) FILTER (WHERE coalesce(x.n, 0) <> y.n)
FROM (SELECT m, count(*) FILTER (WHERE abnormal) AS n FROM shown GROUP BY 1) y
LEFT JOIN (SELECT ts AS m, n FROM status_snapshot WHERE status = 'abnormal') x USING (m)
) t ORDER BY 1;
