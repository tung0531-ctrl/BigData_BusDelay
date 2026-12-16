-- Phần riêng của gói xem thử, chạy sau khi nạp dữ liệu mẫu. Dashboard và infra/sql/*.sql dùng nguyên bản như hệ thống thật.
-- Dữ liệu mẫu có ngày cố định, còn dashboard tính theo now(). Nên trong database này now() đứng yên ở cuối dữ liệu mẫu:
-- schema demo đứng trước pg_catalog trong search_path, nên now() trong mọi câu truy vấn và hàm SQL là demo.now().
CREATE SCHEMA demo;
SELECT format('CREATE FUNCTION demo.now() RETURNS timestamptz LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$ SELECT %L::timestamptz $$',
              ready_ts) FROM public.stream_progress WHERE id = 1 \gexec
-- view gắn cứng now() lúc được tạo, nên phải tạo lại sau khi đổi search_path
SELECT pg_get_viewdef('public.baseline_cell'::regclass) AS baseline \gset
ALTER DATABASE busdelay SET search_path = demo, pg_catalog, public;
SET search_path = demo, pg_catalog, public;
CREATE OR REPLACE VIEW public.baseline_cell AS :baseline

-- giờ phát lại vẫn phải chạy, nên dùng đồng hồ thật (khớp biến t_start của dashboard)
CREATE OR REPLACE FUNCTION public.play_clock(p bigint, s bigint, k integer) RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
  SELECT CASE WHEN p = 0 THEN now() ELSE least(now(), to_timestamp(p) + (clock_timestamp() - to_timestamp(s)) * k) END $$;
CREATE OR REPLACE FUNCTION public.live_label() RETURNS text LANGUAGE sql STABLE AS $$
  SELECT 'Dữ liệu mẫu · đứng ở ' || to_char(now() AT TIME ZONE 'America/New_York', 'DD/MM/YYYY HH24:MI') $$;

ANALYZE;
CREATE ROLE grafana LOGIN PASSWORD :'grafana_pw';
GRANT USAGE ON SCHEMA public, demo TO grafana;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana;
CREATE TABLE demo.ready AS SELECT now() AS at;   -- healthcheck: có bảng này nghĩa là đã nạp trọn vẹn
