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

-- Độ trễ THỰC TẾ (quyết định 14/12): thời điểm xe thực sự qua trạm - giờ theo lịch, từ vị trí xe (Spark Streaming,
-- delay_logic.stop_passages). Mỗi (chuyến, trạm, ngày) một dòng, giữ lần quan sát sớm nhất. Mọi số liệu độ trễ trên
-- dashboard và cảnh báo dùng bảng này; delay_event (dự đoán) chỉ còn hiện trong khung thông tin khi trỏ chuột.
CREATE TABLE IF NOT EXISTS stop_passage (
  trip_id       text        NOT NULL,
  stop_sequence integer     NOT NULL,
  scheduled_ts  timestamptz NOT NULL,                 -- giờ theo lịch (trạm đầu: giờ đi; còn lại: giờ đến)
  stop_id       text,
  route_id      text,
  direction_id  smallint,
  vehicle_id    text,
  passed_ts     timestamptz NOT NULL,                 -- lúc xe qua trạm (sai số ~20 giây)
  delay_sec     integer,                              -- passed_ts - scheduled_ts; âm = sớm
  PRIMARY KEY (trip_id, stop_sequence, scheduled_ts)
);
SELECT create_hypertable('stop_passage', by_range('scheduled_ts', INTERVAL '1 day'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS stop_passage_trip ON stop_passage (trip_id, passed_ts DESC);
CREATE INDEX IF NOT EXISTS stop_passage_passed ON stop_passage (passed_ts DESC);
CREATE INDEX IF NOT EXISTS stop_passage_vehicle ON stop_passage (vehicle_id, passed_ts DESC);  -- lịch sử hành trình một xe
SELECT add_retention_policy('stop_passage', INTERVAL '4 weeks', if_not_exists => TRUE);
CREATE TABLE IF NOT EXISTS stg_stop_passage (LIKE stop_passage);
-- first_sight (15/12): lần đầu thấy lại xe sau hơn 2 phút không có vị trí (bộ thu/stream bị ngắt, xe mới bật máy): trạm vừa qua
-- có thể đã qua từ trước, không biết đúng lúc nào. Giữ dòng lại nhưng không dùng làm số đo. advance_ready() đánh dấu.
ALTER TABLE stop_passage ADD COLUMN IF NOT EXISTS first_sight boolean NOT NULL DEFAULT false;

-- Mốc "dữ liệu đã đủ" (15/12), một dòng: mọi luồng ghi đều đã xử lý hết dữ liệu tới ready_ts và cảnh báo đã đánh giá tới đó.
-- Màn hình trực tiếp chỉ hiện tới mốc này (data_clock), nên lúc stream vừa bật và đang đuổi kịp không có số liệu nửa vời.
CREATE TABLE IF NOT EXISTS stream_progress (id integer PRIMARY KEY DEFAULT 1 CHECK (id = 1), ready_ts timestamptz, updated_at timestamptz);
INSERT INTO stream_progress (ready_ts, updated_at) SELECT max(ts), now() FROM vehicle_position ON CONFLICT DO NOTHING;
-- Tên trạm (GTFS stops), Spark Streaming ghi đè lúc khởi động
CREATE TABLE IF NOT EXISTS gtfs_stop (stop_id text PRIMARY KEY, stop_name text);

-- ===================== CẢNH BÁO (quyết định 14/12) =====================
-- Mức trễ thường lệ theo tuyến/loại ngày/giờ (giờ Boston), do Spark Batch (history_analysis.py) ghi đè từ dữ liệu lịch sử.
CREATE TABLE IF NOT EXISTS report_route_hour (
  route_id text, day_type text, hour integer, n bigint, avg_delay_sec double precision);

-- Như trên, tách theo năm (Spark Batch ghi đè); view baseline_cell (dashboard.sql) dựa vào bảng này.
CREATE TABLE IF NOT EXISTS report_route_hour_year (
  year integer, route_id text, day_type text, hour integer, n bigint, avg_delay_sec double precision);

-- Mỗi sự việc một dòng: mở khi điều kiện xảy ra, đóng (ended_at) khi đã hết liên tục 2 phút. Giữ lâu dài.
CREATE TABLE IF NOT EXISTS alert (
  id          bigserial PRIMARY KEY,
  kind        text NOT NULL,          -- route_abnormal | vehicle_late | stationary | signal_lost
  subject     text NOT NULL,          -- mã tuyến (route_abnormal) hoặc mã xe
  route_id    text,
  vehicle_id  text,
  trip_id     text,
  started_at  timestamptz NOT NULL,   -- lúc điều kiện bắt đầu đúng
  ended_at    timestamptz,            -- null = đang mở
  last_value  double precision,       -- giây trễ vượt mốc / mét di chuyển / phút mất tín hiệu
  detail      text,
  updated_at  timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS alert_open_one ON alert (kind, subject) WHERE ended_at IS NULL;
CREATE INDEX IF NOT EXISTS alert_started ON alert (started_at DESC);
-- Trạm cuối của mỗi chuyến trong lịch đang dùng; Spark Streaming ghi đè lúc khởi động.
CREATE TABLE IF NOT EXISTS trip_last_stop (trip_id text PRIMARY KEY, last_stop_sequence integer);
-- Trạm cuối của MỌI chuyến từng nạp (trip_last_stop chỉ có các ngày đang chạy): để ghi chú "Bến cuối" trong lịch sử hành trình.
-- Spark (stream, tính bù) gọi remember_terminals() sau khi ghi trip_last_stop.
-- stop_id, arrival_sec: trạm và giờ đến theo lịch ở bến cuối (số giây từ nửa đêm ngày khai thác, có thể > 86400).
CREATE TABLE IF NOT EXISTS trip_terminal (trip_id text PRIMARY KEY, last_stop_sequence integer);
ALTER TABLE trip_last_stop ADD COLUMN IF NOT EXISTS stop_id text, ADD COLUMN IF NOT EXISTS arrival_sec integer;
ALTER TABLE trip_terminal ADD COLUMN IF NOT EXISTS stop_id text, ADD COLUMN IF NOT EXISTS arrival_sec integer;
CREATE OR REPLACE FUNCTION remember_terminals() RETURNS void LANGUAGE sql AS $$
  INSERT INTO trip_terminal (trip_id, last_stop_sequence, stop_id, arrival_sec)
  SELECT trip_id, last_stop_sequence, stop_id, arrival_sec FROM trip_last_stop WHERE stop_id IS NOT NULL
  ON CONFLICT (trip_id) DO UPDATE SET last_stop_sequence = EXCLUDED.last_stop_sequence, stop_id = EXCLUDED.stop_id, arrival_sec = EXCLUDED.arrival_sec
  WHERE (trip_terminal.last_stop_sequence, trip_terminal.stop_id, trip_terminal.arrival_sec)
        IS DISTINCT FROM (EXCLUDED.last_stop_sequence, EXCLUDED.stop_id, EXCLUDED.arrival_sec) $$;
SELECT remember_terminals();
-- Điều kiện đang đúng nhưng chưa đủ thời gian giữ (xe trễ nghiêm trọng cần liên tục 3 phút)
CREATE TABLE IF NOT EXISTS alert_candidate (
  kind text, subject text, first_seen timestamptz, last_seen timestamptz, PRIMARY KEY (kind, subject));

-- Đánh giá lại mọi cảnh báo. Spark Streaming gọi sau mỗi lô vị trí xe (~20 giây). Mốc thời gian t = vị trí mới nhất
-- (không dùng giờ hệ thống), nên phát lại dữ liệu cũ vẫn ra đúng cảnh báo. Trả về số cảnh báo được mở/cập nhật.
--   route_abnormal, vehicle_late: lấy thẳng từ fleet_at(t) (infra/sql/dashboard.sql), cùng nguồn với bản đồ và các bảng;
--   quy tắc so sánh ghi ở đó. vehicle_late phải kéo dài liên tục 3 phút.
--   stationary:     di chuyển < 50 m trong 10 phút, đang giữa hành trình.
--   signal_lost:    không có vị trí mới > 5 phút khi đang giữa hành trình (vị trí cuối trong 60 phút qua) và còn hơn
--                   2 trạm tới bến cuối: xe hay ngừng gửi vị trí ở 1–2 trạm cuối khi kết thúc chuyến (quyết định 14/12).
--   "Giữa hành trình" = không ở bến đầu (trạm 1), chưa tới bến cuối (trip_last_stop), chuyến đang có dự đoán.
-- p_at: đánh giá tại thời điểm này (luồng tính bù chạy lại theo từng phút của khoảng đã qua); mặc định = thời điểm mới nhất mà
-- cả vị trí xe lẫn lượt qua trạm đều đã ghi (hai luồng ghi riêng, luồng qua trạm có thể chậm hơn), chậm nhất 2 phút sau vị trí mới nhất.
DROP FUNCTION IF EXISTS refresh_alerts();
CREATE OR REPLACE FUNCTION refresh_alerts(p_at timestamptz DEFAULT NULL) RETURNS integer LANGUAGE plpgsql AS $fn$
DECLARE
  t timestamptz;
  changed int;
  m timestamptz;
  feed_from timestamptz;
BEGIN
  t := p_at;
  IF t IS NULL THEN
    SELECT max(ts) INTO t FROM vehicle_position WHERE ts > now() - INTERVAL '2 days';
    t := least(t, greatest(t - INTERVAL '2 minutes',
                           (SELECT max(passed_ts) FROM stop_passage WHERE passed_ts > now() - INTERVAL '2 days')));
  END IF;
  IF t IS NULL THEN RETURN 0; END IF;

  CREATE TEMP TABLE IF NOT EXISTS _cur (kind text, subject text, route_id text, vehicle_id text, trip_id text,
                                        value double precision, detail text, hold interval) ON COMMIT DROP;
  TRUNCATE _cur;

  -- 1, 2: trễ theo tuyến và theo xe
  WITH f AS MATERIALIZED (SELECT * FROM fleet_at(t))
  INSERT INTO _cur
  SELECT 'route_abnormal', f.route_id, f.route_id, NULL, NULL, max(f.route_avg_sec - f.usual_sec),
         format('TB %s xe có số đo trễ %s phút; thường lệ giờ này %s phút', max(f.n_route), phut(max(f.route_avg_sec)),
                phut(max(f.usual_sec))), INTERVAL '0'
  FROM f WHERE f.route_abnormal GROUP BY f.route_id
  UNION ALL
  SELECT 'vehicle_late', f.vehicle_id, f.route_id, f.vehicle_id, f.trip_id, f.delay_sec - f.ref_sec,
         compare_note(f.delay_sec, f.ref_kind, f.n_other, f.ref_sec), INTERVAL '3 minutes'
  FROM f WHERE f.is_late;

  -- 3: đứng yên (khung bao các vị trí trong 10 phút < 50 m)
  WITH w AS (SELECT vehicle_id, max(trip_id) AS trip_id, max(route_id) AS route_id,
                    min(current_stop_sequence) AS min_seq, max(current_stop_sequence) AS max_seq,
                    sqrt(power((max(lat) - min(lat)) * 111320, 2)
                         + power((max(lon) - min(lon)) * 111320 * cos(radians(avg(lat))), 2)) AS extent_m
             FROM vehicle_position WHERE ts > t - INTERVAL '10 minutes' AND ts <= t
             GROUP BY vehicle_id
             HAVING min(ts) <= t - INTERVAL '9 minutes'      -- quan sát đủ ~10 phút (vị trí ~20 giây/lần)
                AND max(ts) > t - INTERVAL '5 minutes'       -- vẫn đang gửi vị trí (không thì là mất tín hiệu)
                AND count(DISTINCT trip_id) = 1)
  INSERT INTO _cur
  SELECT 'stationary', w.vehicle_id, w.route_id, w.vehicle_id, w.trip_id, w.extent_m,
         format('Di chuyển %s m trong 10 phút, đang ở trạm thứ %s', round(w.extent_m::numeric), w.max_seq), INTERVAL '0'
  FROM w
  WHERE w.extent_m < 50 AND w.min_seq > 1
    AND w.max_seq < coalesce((SELECT last_stop_sequence FROM trip_last_stop s WHERE s.trip_id = w.trip_id), 2147483647)
    AND EXISTS (SELECT 1 FROM delay_event e WHERE e.trip_id = w.trip_id AND e.ts > t - INTERVAL '5 minutes' AND e.ts <= t);

  -- 4: mất tín hiệu (vị trí cuối 5–60 phút trước, lúc đó đang giữa hành trình). Nguồn dữ liệu bị ngắt (bộ thu dừng, máy ngủ,
  -- mất mạng: 2 phút liền không xe nào có vị trí) thì không kết luận cho xe thấy lần cuối trước chỗ ngắt.
  SELECT max(x) INTO feed_from FROM generate_series(t - INTERVAL '60 minutes', t, INTERVAL '1 minute') x
  WHERE NOT EXISTS (SELECT 1 FROM vehicle_position p WHERE p.ts > x - INTERVAL '2 minutes' AND p.ts <= x);
  INSERT INTO _cur
  SELECT 'signal_lost', l.vehicle_id, l.route_id, l.vehicle_id, l.trip_id, extract(epoch FROM t - l.ts) / 60,
         format('Không có vị trí mới %s phút, lần cuối ở trạm thứ %s', round(extract(epoch FROM t - l.ts) / 60), l.current_stop_sequence),
         INTERVAL '0'
  FROM (SELECT DISTINCT ON (vehicle_id) vehicle_id, trip_id, route_id, ts, current_stop_sequence
        FROM vehicle_position WHERE ts > t - INTERVAL '60 minutes' AND ts <= t ORDER BY vehicle_id, ts DESC) l
  WHERE l.ts <= t - INTERVAL '5 minutes' AND l.current_stop_sequence > 1 AND l.ts > coalesce(feed_from, '-infinity')
    AND l.current_stop_sequence < coalesce((SELECT last_stop_sequence FROM trip_last_stop s WHERE s.trip_id = l.trip_id), 2147483647) - 2
    AND EXISTS (SELECT 1 FROM delay_event e WHERE e.trip_id = l.trip_id
                AND e.ts BETWEEN l.ts - INTERVAL '3 minutes' AND l.ts + INTERVAL '1 minute');

  -- Vòng đời: ứng viên -> mở khi giữ đủ lâu -> đóng khi điều kiện hết
  DELETE FROM alert_candidate c WHERE NOT EXISTS (SELECT 1 FROM _cur WHERE kind = c.kind AND subject = c.subject);
  INSERT INTO alert_candidate SELECT DISTINCT kind, subject, t, t FROM _cur
  ON CONFLICT (kind, subject) DO UPDATE SET last_seen = EXCLUDED.last_seen;

  INSERT INTO alert (kind, subject, route_id, vehicle_id, trip_id, started_at, last_value, detail, updated_at)
  SELECT c.kind, c.subject, c.route_id, c.vehicle_id, c.trip_id, ac.first_seen, c.value, c.detail, t
  FROM _cur c JOIN alert_candidate ac USING (kind, subject)
  WHERE ac.first_seen <= t - c.hold
     OR EXISTS (SELECT 1 FROM alert o WHERE o.kind = c.kind AND o.subject = c.subject AND o.ended_at IS NULL)
  ON CONFLICT (kind, subject) WHERE ended_at IS NULL
  DO UPDATE SET last_value = EXCLUDED.last_value, detail = EXCLUDED.detail, route_id = EXCLUDED.route_id,
                trip_id = EXCLUDED.trip_id, updated_at = EXCLUDED.updated_at;
  GET DIAGNOSTICS changed = ROW_COUNT;

  -- Chống nhấp nháy quanh ngưỡng: chỉ đóng khi điều kiện đã hết liên tục 2 phút; giờ kết thúc = lần cuối còn đúng.
  UPDATE alert a SET ended_at = a.updated_at
  WHERE a.ended_at IS NULL AND a.updated_at <= t - INTERVAL '2 minutes'
    AND NOT EXISTS (SELECT 1 FROM _cur c WHERE c.kind = a.kind AND c.subject = a.subject);

  -- Qua mốc 5 phút mới: chụp số xe theo trạng thái (record_status_snapshot, infra/sql/dashboard.sql). Lỗi ở bước này
  -- (vd chưa áp dashboard.sql) chỉ ghi chú, không làm hỏng việc cảnh báo.
  m := time_bucket(INTERVAL '5 minutes', t);
  BEGIN
    IF NOT EXISTS (SELECT 1 FROM status_snapshot WHERE ts = m) THEN PERFORM record_status_snapshot(m); END IF;
  EXCEPTION WHEN OTHERS THEN RAISE NOTICE 'record_status_snapshot lỗi: %', SQLERRM;
  END;
  RETURN changed;
END
$fn$;

-- Dữ liệu đã đủ tới p_ready: đánh dấu các lượt qua trạm không rõ giờ, đánh giá BÙ cảnh báo và ảnh chụp theo từng phút cho cả
-- đoạn từ mốc trước (lúc stream đang đuổi kịp không đánh giá gì), rồi mới công bố mốc mới. Stream gọi khi đã đuổi kịp,
-- luồng tính bù gọi sau mỗi phần. Trả về mốc đang công bố. Đoạn bù tối đa 6 giờ mỗi lần gọi.
CREATE OR REPLACE FUNCTION advance_ready(p_ready timestamptz) RETURNS timestamptz LANGUAGE plpgsql AS $fn$
DECLARE prev timestamptz;
BEGIN
  SELECT ready_ts INTO prev FROM stream_progress WHERE id = 1 FOR UPDATE;
  IF p_ready IS NULL OR p_ready <= prev THEN
    UPDATE stream_progress SET updated_at = now() WHERE id = 1;
    RETURN prev;
  END IF;
  prev := greatest(coalesce(prev, p_ready - INTERVAL '5 minutes'), p_ready - INTERVAL '6 hours');
  PERFORM mark_first_sight(prev - INTERVAL '3 minutes', p_ready);
  IF p_ready - prev > INTERVAL '90 seconds' THEN
    PERFORM refresh_alerts_range(prev + INTERVAL '1 minute', p_ready - INTERVAL '10 seconds');
  END IF;
  PERFORM refresh_alerts_range(p_ready, p_ready);
  INSERT INTO stream_progress (id, ready_ts, updated_at) VALUES (1, p_ready, now())
  ON CONFLICT (id) DO UPDATE SET ready_ts = EXCLUDED.ready_ts, updated_at = EXCLUDED.updated_at;
  RETURN p_ready;
END
$fn$;

CREATE OR REPLACE FUNCTION mark_first_sight(a timestamptz, b timestamptz) RETURNS void LANGUAGE sql AS $$
  UPDATE stop_passage s SET first_sight = x.f
  FROM (SELECT q.trip_id, q.stop_sequence, q.scheduled_ts,
               NOT EXISTS (SELECT 1 FROM vehicle_position v WHERE v.vehicle_id = q.vehicle_id AND v.ts < q.passed_ts
                           AND v.ts >= q.passed_ts - INTERVAL '2 minutes') AS f
        FROM stop_passage q WHERE q.passed_ts > a AND q.passed_ts <= b
          AND q.scheduled_ts BETWEEN a - INTERVAL '5 hours' AND b + INTERVAL '5 hours') x
  WHERE s.trip_id = x.trip_id AND s.stop_sequence = x.stop_sequence AND s.scheduled_ts = x.scheduled_ts AND s.first_sight <> x.f $$;

-- Luồng tính bù: đánh giá cảnh báo lần lượt theo từng mốc (mặc định 1 phút) từ a tới b, như stream đã chạy lúc đó.
CREATE OR REPLACE FUNCTION refresh_alerts_range(a timestamptz, b timestamptz, step interval DEFAULT INTERVAL '1 minute')
RETURNS integer LANGUAGE plpgsql AS $fn$
DECLARE t timestamptz := a; n int := 0;
BEGIN
  WHILE t <= b LOOP
    -- bỏ qua đoạn nguồn dữ liệu bị ngắt: stream cũng không đánh giá lúc không có vị trí mới
    IF EXISTS (SELECT 1 FROM vehicle_position p WHERE p.ts > t - INTERVAL '2 minutes' AND p.ts <= t) THEN
      PERFORM refresh_alerts(t); n := n + 1;
    END IF;
    t := t + step;
  END LOOP;
  RETURN n;
END
$fn$;
