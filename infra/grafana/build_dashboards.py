"""Sinh file JSON của các dashboard Grafana từ SQL dễ đọc. Chạy: py infra/grafana/build_dashboards.py
Ra: infra/grafana/dashboards/realtime.json, replay.json (nạp vào cụm bằng infra/grafana/deploy.sh).
Ngưỡng mức trễ theo ghi chú triển khai, mục 9: sớm < -1 phút; đúng giờ -1..5; trễ 5..10; nghiêm trọng > 10.
"""
import json
import os

DS = {"type": "grafana-postgresql-datasource", "uid": "timescaledb"}
OUT = os.path.join(os.path.dirname(__file__), "dashboards")

# Mức trễ dạng số để tô màu: 0 sớm, 1 đúng giờ, 2 trễ, 3 nghiêm trọng, 4 không xác định
LEVEL_SQL = """case when d.delay_sec is null then 4 when d.delay_sec < -60 then 0 when d.delay_sec <= 300 then 1
       when d.delay_sec <= 600 then 2 else 3 end"""
LEVEL_FIELD = {
    "thresholds": {"mode": "absolute", "steps": [
        {"color": "blue", "value": None}, {"color": "green", "value": 1}, {"color": "orange", "value": 2},
        {"color": "red", "value": 3}, {"color": "#8e8e8e", "value": 4}]},
    # mỗi mức kèm màu, để chú giải bản đồ hiện chữ thay vì mã số
    "mappings": [{"type": "value", "options": {
        "0": {"text": "Sớm", "color": "blue", "index": 0}, "1": {"text": "Đúng giờ", "color": "green", "index": 1},
        "2": {"text": "Trễ 5–10 phút", "color": "orange", "index": 2},
        "3": {"text": "Trễ trên 10 phút", "color": "red", "index": 3},
        "4": {"text": "Không xác định", "color": "#8e8e8e", "index": 4}}}],
    "color": {"mode": "thresholds"},
}
# Chuyến xe đang chạy: vị trí mới nhất của mỗi xe trong 5 phút. TripUpdates có cả các chuyến sắp chạy đã gán xe,
# nên mọi số liệu "đang chạy" chỉ lấy chuyến trùng với chuyến hiện tại của xe (một xe một dòng).
CURRENT = """select distinct on (vehicle_id) vehicle_id, trip_id, route_id, lat, lon
  from vehicle_position where ts > now() - interval '5 minutes' order by vehicle_id, ts desc"""
LATEST_DELAY = """select distinct on (trip_id) trip_id, stop_id, delay_sec, scheduled_ts, predicted_ts
  from delay_event where ts > now() - interval '10 minutes' order by trip_id, ts desc"""
RUNNING = f"""v as ({CURRENT}), d as ({LATEST_DELAY}),
r as (select v.*, d.stop_id, d.delay_sec, d.scheduled_ts, d.predicted_ts from v join d using (trip_id))"""

# Cảnh báo (bảng alert, do refresh_alerts() trong TimescaleDB mở/đóng). Chỉ tính cảnh báo được cập nhật trong 5 phút,
# để khi luồng xử lý dừng thì dashboard không hiện cảnh báo cũ như đang mở.
OPEN_ALERT = "from alert where ended_at is null and updated_at > now() - interval '5 minutes'"
ALERTS = [  # mã, nhãn, màu
    ("route_abnormal", "Tuyến trễ bất thường", "red"),
    ("vehicle_late", "Xe trễ nghiêm trọng", "purple"),
    ("stationary", "Xe đứng yên", "yellow"),
    ("signal_lost", "Mất tín hiệu", "#f2f2f2"),  # nền bản đồ tối: trắng mới nổi
]
ALERT_LABEL = "case kind " + " ".join(f"when '{k}' then '{t}'" for k, t, _ in ALERTS) + " end"
ALERT_COLORS = [{"type": "value", "options": {t: {"color": c, "index": i} for i, (_, t, c) in enumerate(ALERTS)}}]


def target(sql, fmt="table"):
    return {"refId": "A", "datasource": DS, "format": fmt, "rawQuery": True, "editorMode": "code", "rawSql": sql.strip()}


def panel(pid, kind, title, x, y, w, h, sql, fmt="table", desc="", **extra):
    p = {"id": pid, "type": kind, "title": title, "description": desc, "datasource": DS,
         "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, fmt)]}
    p.update(extra)
    return p


def stat(pid, title, x, sql, unit="none", color="text", desc=""):
    return panel(pid, "stat", title, x, 0, 6, 4, sql, desc=desc,
                 fieldConfig={"defaults": {"unit": unit, "color": {"mode": "fixed", "fixedColor": color}}, "overrides": []},
                 options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                          "colorMode": "value", "graphMode": "none", "textMode": "value", "justifyMode": "center"})


def geomap(pid, title, x, y, w, h, sql, layer, desc=""):
    return panel(pid, "geomap", title, x, y, w, h, sql, desc=desc,
                 fieldConfig=layer.pop("fieldConfig"),
                 options={"view": {"id": "coords", "lat": 42.34, "lon": -71.08, "zoom": 11, "allLayers": True},
                          "controls": {"showZoom": True, "mouseWheelZoom": True, "showScale": True},
                          "basemap": {"type": "default", "name": "Nền bản đồ"},
                          "layers": [layer], "tooltip": {"mode": "details"}})


def dashboard(uid, title, panels, time_from, refresh, variables=()):
    return {"uid": uid, "title": title, "tags": ["busdelay"], "timezone": "browser", "editable": True,
            "schemaVersion": 41, "refresh": refresh, "time": {"from": time_from, "to": "now"},
            "templating": {"list": list(variables)}, "panels": panels, "annotations": {"list": []}}


def route_variable(name="route", label="Tuyến"):
    return {"name": name, "label": label, "type": "query", "datasource": DS, "refresh": 2, "sort": 3,
            "query": "select distinct route_id from route_delay_1m where bucket > now() - interval '7 days' order by 1",
            "definition": "tuyến có dữ liệu trong 7 ngày", "current": {"text": "1", "value": "1"}}


# ---------- Dashboard 1: thời gian thực ----------
realtime = dashboard("busdelay-realtime", "Xe buýt MBTA – thời gian thực", [
    stat(1, "Xe đang hoạt động", 0, """
select count(distinct vehicle_id) as "Xe" from vehicle_position where ts > now() - interval '5 minutes'""",
         desc="Xe có vị trí mới trong 5 phút gần nhất."),
    stat(2, "Xe đang trễ trên 5 phút (dự đoán)", 6, f"""
with {RUNNING} select count(*) filter (where delay_sec > 300) as "Xe" from r""", color="orange",
         desc="Xe đang chạy (có vị trí trong 5 phút) mà chuyến hiện tại trễ trên 5 phút tại trạm kế tiếp."),
    stat(3, "Tỷ lệ xe trễ (dự đoán)", 12, f"""
with {RUNNING}
select 100.0 * count(*) filter (where delay_sec > 300) / nullif(count(*), 0) as "Tỷ lệ" from r""",
         unit="percent", color="orange", desc="Trên số xe đang chạy có độ trễ."),
    stat(4, "Cảnh báo đang mở", 18, f"""select count(*) as "Cảnh báo" {OPEN_ALERT}""", color="red",
         desc="Tổng số cảnh báo đang mở, cả 4 loại. Chi tiết ở hàng bên dưới và bảng \"Cảnh báo đang mở\"."),
    # hàng số đếm từng loại cảnh báo
    *[stat(20 + i, t, 6 * i, f"""select count(*) as "{t}" {OPEN_ALERT} and kind = '{k}'""", color=c, desc=d)
      | {"gridPos": {"x": 6 * i, "y": 4, "w": 6, "h": 3}}
      for i, ((k, t, c), d) in enumerate(zip(ALERTS, [
          "Tuyến có độ trễ trung bình hiện tại (các xe đang chạy, ít nhất 3 xe) cao hơn mức thường lệ của chính tuyến "
          "ở cùng loại ngày và giờ (từ dữ liệu lịch sử MBTA 2025–2026) từ 10 phút trở lên.",
          "Xe trễ hơn độ trễ trung bình của các xe khác cùng tuyến từ 15 phút trở lên, liên tục ít nhất 3 phút.",
          "Xe di chuyển dưới 50 m trong 10 phút khi đang giữa hành trình (không tính bến đầu, bến cuối).",
          "Xe không gửi vị trí mới quá 5 phút khi đang giữa hành trình (không tính xe đã về bến cuối).",
      ]))],
    # chú giải Geomap chỉ hiện theo ngưỡng số ("1+", "2+"), nên tắt và ghi chú màu ngay trong tiêu đề
    geomap(5, "Bản đồ xe buýt — 🔵 sớm · 🟢 đúng giờ · 🟠 trễ 5–10 phút · 🔴 trễ trên 10 phút · ⚪ không rõ "
              "| ★ cảnh báo: 🟣 trễ nghiêm trọng · 🟡 đứng yên · ⚪ mất tín hiệu",
           0, 7, 15, 17, "", {"fieldConfig": {"defaults": {}, "overrides": [
               {"matcher": {"id": "byName", "options": "Mức"},
                "properties": [{"id": k, "value": v} for k, v in LEVEL_FIELD.items()]},
               {"matcher": {"id": "byName", "options": "Cảnh báo"},
                "properties": [{"id": "mappings", "value": ALERT_COLORS}, {"id": "color", "value": {"mode": "thresholds"}},
                               {"id": "thresholds", "value": {"mode": "absolute", "steps": [{"color": "red", "value": None}]}}]}]}},
           desc="Vị trí mới nhất trong 5 phút. Xanh dương: sớm; xanh lá: đúng giờ; cam: trễ 5–10 phút; "
                "đỏ: trễ trên 10 phút; xám: không có độ trễ (chuyến tăng cường, chưa có dự đoán). "
                "Ngôi sao: xe đang có cảnh báo (tím: trễ nghiêm trọng, vàng: đứng yên, trắng: mất tín hiệu); xe mất tín hiệu hiện ở vị trí cuối cùng đã biết.")
    | {"targets": [
        target(f"""with v as ({CURRENT}), d as ({LATEST_DELAY})
select v.lat as latitude, v.lon as longitude, v.vehicle_id as "Xe", v.route_id as "Tuyến",
       round(d.delay_sec / 60.0, 1) as "Trễ (phút)", d.stop_id as "Trạm kế tiếp", {LEVEL_SQL} as "Mức"
from v left join d using (trip_id)"""),
        # vị trí cuối cùng đã biết của xe có cảnh báo (xe mất tín hiệu không còn trong 5 phút gần nhất)
        dict(target(f"""select distinct on (a.vehicle_id) p.lat as latitude, p.lon as longitude, a.vehicle_id as "Xe",
       a.route_id as "Tuyến", {ALERT_LABEL} as "Cảnh báo", a.detail as "Chi tiết"
from (select * {OPEN_ALERT} and vehicle_id is not null) a
join vehicle_position p on p.vehicle_id = a.vehicle_id and p.ts > now() - interval '70 minutes'
order by a.vehicle_id, p.ts desc"""), refId="B")]}
    | {"options": {"view": {"id": "coords", "lat": 42.34, "lon": -71.08, "zoom": 11, "allLayers": True},
                   "controls": {"showZoom": True, "mouseWheelZoom": True, "showScale": True},
                   "basemap": {"type": "default", "name": "Nền bản đồ"}, "tooltip": {"mode": "details"},
                   "layers": [
                       {"type": "markers", "name": "Xe buýt", "tooltip": True,
                        "filterData": {"id": "byRefId", "options": "A"},
                        "location": {"mode": "coords", "latitude": "latitude", "longitude": "longitude"},
                        "config": {"showLegend": False, "style": {"size": {"fixed": 6}, "opacity": 0.9,
                                                                 "color": {"field": "Mức", "fixed": "green"}}}},
                       {"type": "markers", "name": "Cảnh báo", "tooltip": True,
                        "filterData": {"id": "byRefId", "options": "B"},
                        "location": {"mode": "coords", "latitude": "latitude", "longitude": "longitude"},
                        "config": {"showLegend": False, "style": {"size": {"fixed": 13}, "opacity": 1,
                                                                 "symbol": {"mode": "fixed", "fixed": "img/icons/marker/star.svg"},
                                                                 "color": {"field": "Cảnh báo", "fixed": "red"}}}}]}},
    panel(6, "table", "10 tuyến trễ nhất (xe đang chạy)", 15, 7, 9, 9, f"""
with {RUNNING}
select route_id as "Tuyến", round(avg(delay_sec) / 60.0, 1) as "Trễ TB (phút)",
       round(max(delay_sec) / 60.0, 1) as "Trễ lớn nhất (phút)", count(*) as "Số xe"
from r group by route_id order by 2 desc limit 10""",
          desc="Trung bình độ trễ của các xe đang chạy trên từng tuyến, tính tại trạm kế tiếp.",
          fieldConfig={"defaults": {}, "overrides": [{"matcher": {"id": "byName", "options": "Trễ TB (phút)"},
                       "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                      {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                          {"color": "green", "value": None}, {"color": "orange", "value": 5},
                                          {"color": "red", "value": 10}]}}]}]},
          options={"showHeader": True}),
    panel(7, "table", "Xe đang trễ nhiều nhất", 15, 16, 9, 8, f"""
with {RUNNING}
select route_id as "Tuyến", vehicle_id as "Xe", stop_id as "Trạm kế tiếp",
       round(delay_sec / 60.0, 1) as "Trễ (phút)", to_char(scheduled_ts at time zone 'America/New_York', 'HH24:MI') as "Lịch",
       to_char(predicted_ts at time zone 'America/New_York', 'HH24:MI') as "Dự đoán"
from r where delay_sec > 300 order by delay_sec desc limit 50""",
          desc="Chuyến hiện tại của mỗi xe (một xe một dòng). Giờ hiển thị theo giờ Boston.", options={"showHeader": True}),
    panel(12, "table", "Cảnh báo đang mở", 0, 24, 14, 9, f"""
select {ALERT_LABEL} as "Loại", route_id as "Tuyến", vehicle_id as "Xe",
       to_char(started_at at time zone 'America/New_York', 'HH24:MI') as "Từ lúc",
       round(extract(epoch from updated_at - started_at) / 60) as "Kéo dài (phút)", detail as "Chi tiết"
{OPEN_ALERT}
order by array_position(array[{', '.join(f"'{k}'" for k, _, _ in ALERTS)}], kind), started_at""",
          desc="Mỗi sự việc một dòng; tự đóng khi điều kiện hết. Giờ theo giờ Boston. Đánh giá lại sau mỗi lô dữ liệu (~20 giây).",
          options={"showHeader": True},
          fieldConfig={"defaults": {}, "overrides": [
              {"matcher": {"id": "byName", "options": "Loại"},
               "properties": [{"id": "mappings", "value": ALERT_COLORS},
                              {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                              {"id": "custom.width", "value": 170}]},
              {"matcher": {"id": "byName", "options": "Chi tiết"}, "properties": [{"id": "custom.width", "value": 380}]}]}),
    panel(13, "timeseries", "Cảnh báo mới theo thời gian (15 phút)", 14, 24, 10, 9, f"""
select time_bucket('15 minutes', started_at) as time, {ALERT_LABEL} as metric, count(*) as value
from alert where $__timeFilter(started_at) group by 1, 2 order by 1""", fmt="time_series",
          desc="Số cảnh báo bắt đầu trong mỗi khoảng 15 phút, theo loại.",
          fieldConfig={"defaults": {"custom": {"drawStyle": "bars", "fillOpacity": 70, "stacking": {"mode": "normal"},
                                               "lineWidth": 0}, "decimals": 0},
                       "overrides": [{"matcher": {"id": "byName", "options": t},
                                      "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
                                     for _, t, c in ALERTS]}),
    panel(8, "timeseries", "Độ trễ trung bình toàn mạng theo thời gian", 0, 33, 12, 9, """
select bucket as time, sum(avg_delay_sec * trips) / sum(trips) / 60 as "Trễ TB (phút)",
       100.0 * sum(late_trips) / sum(trips) as "% chuyến trễ"
from route_delay_1m where $__timeFilter(bucket) group by bucket order by bucket""", fmt="time_series",
          fieldConfig={"defaults": {"custom": {"lineWidth": 1, "fillOpacity": 10}}, "overrides": [
              {"matcher": {"id": "byName", "options": "% chuyến trễ"},
               "properties": [{"id": "unit", "value": "percent"}, {"id": "custom.axisPlacement", "value": "right"}]}]}),
    panel(9, "timeseries", "Độ trễ theo thời gian – tuyến $route", 12, 33, 12, 9, """
select bucket as time, avg_delay_sec / 60 as "Trễ TB (phút)", max_delay_sec / 60.0 as "Trễ lớn nhất (phút)",
       trips as "Số chuyến"
from route_delay_1m where route_id = '$route' and $__timeFilter(bucket) order by bucket""", fmt="time_series",
          fieldConfig={"defaults": {"custom": {"lineWidth": 1}}, "overrides": [
              {"matcher": {"id": "byName", "options": "Số chuyến"},
               "properties": [{"id": "custom.axisPlacement", "value": "right"},
                              {"id": "custom.drawStyle", "value": "bars"}, {"id": "custom.fillOpacity", "value": 20}]}]}),
    # Độ trễ thực tế (ước lượng) khi đến trạm, từ bảng stop_arrival: bản dự đoán cuối khi xe còn cách trạm <= 60 giây.
    # Đã kiểm chứng với STOPPED_AT (14/12): lệch trung vị 10 giây, 94% lệch dưới 1 phút.
    stat(10, "Đến trạm trễ trên 5 phút (thực tế, 1 giờ qua)", 0, """
select 100.0 * avg((delay_sec > 300)::int) as "Tỷ lệ" from stop_arrival where observed_at > now() - interval '1 hour'""",
         unit="percent", color="red",
         desc="Tỷ lệ lượt xe đến trạm trễ trên 5 phút so với lịch, trong 1 giờ qua. Giờ đến là ước lượng: bản dự đoán "
              "cuối cùng khi xe còn cách trạm không quá 60 giây (kiểm chứng: lệch trung vị 10 giây so với lúc xe báo đang dừng).")
    | {"gridPos": {"x": 0, "y": 42, "w": 6, "h": 9}},
    panel(11, "timeseries", "Độ trễ dự đoán và thực tế theo thời gian (toàn mạng, 5 phút)", 6, 42, 18, 9, """
select time_bucket('5 minutes', ts) as time, avg(delay_sec) / 60.0 as "Dự đoán tại trạm kế tiếp (phút)"
from delay_event where $__timeFilter(ts) group by 1 order by 1""", fmt="time_series",
          desc="Dự đoán: độ trễ MBTA dự đoán tại trạm kế tiếp. Thực tế: độ trễ khi xe đến trạm (ước lượng).",
          fieldConfig={"defaults": {"unit": "none", "custom": {"lineWidth": 1}}, "overrides": []})
    | {"targets": [
        target("""select time_bucket('5 minutes', ts) as time, avg(delay_sec) / 60.0 as "Dự đoán tại trạm kế tiếp (phút)"
from delay_event where $__timeFilter(ts) group by 1 order by 1""", "time_series"),
        dict(target("""select time_bucket('5 minutes', arrival_ts) as time, avg(delay_sec) / 60.0 as "Thực tế khi đến trạm (phút)"
from stop_arrival where $__timeFilter(arrival_ts) group by 1 order by 1""", "time_series"), refId="B")]},
], "now-3h", "30s", [route_variable()])

# ---------- Dashboard 2: phát lại hành trình ----------
replay = dashboard("busdelay-replay", "Xe buýt MBTA – phát lại hành trình", [
    geomap(1, "Vệt đường đi tuyến $route (màu nhạt → đậm theo thời gian)", 0, 0, 15, 18, """
select lat as latitude, lon as longitude, vehicle_id as "Xe", ts as "Thời điểm",
       extract(epoch from ts) as "Thời gian"
from vehicle_position where route_id = '$route' and $__timeFilter(ts)
order by ts limit 50000""",
           {"type": "markers", "name": "Vệt đường đi", "tooltip": True,
            "location": {"mode": "coords", "latitude": "latitude", "longitude": "longitude"},
            "config": {"showLegend": False, "style": {"size": {"fixed": 4}, "opacity": 0.8,
                                                      "color": {"field": "Thời gian", "fixed": "blue"}}},
            "fieldConfig": {"defaults": {}, "overrides": [
                {"matcher": {"id": "byName", "options": "Thời gian"},
                 "properties": [{"id": "color", "value": {"mode": "continuous-BlPu"}}]}]}},
           desc="Mọi vị trí của các xe chạy tuyến đã chọn trong khoảng thời gian đang chọn. Kéo thanh thời gian "
                "(góc trên bên phải, hoặc kéo chọn trên biểu đồ bên dưới) để xem từng đoạn. Dữ liệu chi tiết giữ 4 tuần."),
    panel(2, "table", "Chuyến trễ trong khoảng đã chọn", 15, 0, 9, 18, """
select to_char(max(ts) at time zone 'America/New_York', 'MM-DD HH24:MI') as "Lúc (Boston)", trip_id as "Chuyến",
       max(vehicle_id) as "Xe", round(max(delay_sec) / 60.0, 1) as "Trễ lớn nhất (phút)"
from delay_event where route_id = '$route' and $__timeFilter(ts) and delay_sec > 300
group by trip_id order by 4 desc limit 100""", options={"showHeader": True}),
    panel(3, "timeseries", "Độ trễ tuyến $route theo phút (kéo chọn để thu hẹp khoảng thời gian)", 0, 18, 24, 8, """
select bucket as time, avg_delay_sec / 60 as "Trễ TB (phút)", max_delay_sec / 60.0 as "Trễ lớn nhất (phút)"
from route_delay_1m where route_id = '$route' and $__timeFilter(bucket) order by bucket""", fmt="time_series",
          fieldConfig={"defaults": {"custom": {"lineWidth": 1}}, "overrides": []}),
], "now-1h", "", [route_variable()])

# ---------- Dashboard 3: báo cáo định kỳ (bảng report_* do Spark Batch ghi; dữ liệu lịch sử MBTA 2025–2026) ----------
def bars(pid, title, x, y, w, h, sql, xfield, unit="percent", desc=""):
    return panel(pid, "barchart", title, x, y, w, h, sql, desc=desc,
                 fieldConfig={"defaults": {"unit": unit, "custom": {"fillOpacity": 80}}, "overrides": []},
                 options={"xField": xfield, "orientation": "auto", "showValue": "never", "barWidth": 0.8,
                          "legend": {"showLegend": True, "displayMode": "list", "placement": "bottom"}})


def table(pid, title, x, y, w, h, sql, desc=""):
    return panel(pid, "table", title, x, y, w, h, sql, desc=desc, options={"showHeader": True},
                 fieldConfig={"defaults": {}, "overrides": []})


reports = dashboard("busdelay-reports", "Xe buýt MBTA – báo cáo định kỳ", [
    bars(1, "Tỷ lệ điểm đo trễ trên 5 phút theo giờ trong ngày", 0, 0, 12, 9, """
select lpad(hour::text, 2, '0') || 'h' as "Giờ",
       max(late_rate_pct) filter (where day_type = 'ngày thường') as "Ngày thường",
       max(late_rate_pct) filter (where day_type = 'cuối tuần') as "Cuối tuần"
from report_hour group by hour order by hour""", "Giờ",
         desc="Theo giờ theo lịch (giờ Boston). Chỉ các điểm đo theo lịch (standard_type = Schedule)."),
    bars(2, "Xu hướng theo tháng: tỷ lệ trễ trên 5 phút", 12, 0, 12, 9, """
select to_char(month, 'YYYY-MM') as "Tháng", late_rate_pct as "Tỷ lệ trễ" from report_month order by month""", "Tháng"),
    table(3, "20 tuyến có tỷ lệ trễ cao nhất", 0, 9, 8, 11, """
select route_id as "Tuyến", late_rate_pct as "% trễ", median_delay_min as "Trung vị (phút)",
       p90_delay_min as "P90 (phút)", n as "Số điểm đo"
from report_route order by late_rate_pct desc limit 20"""),
    table(4, "Điểm nghẽn: mốc thời gian hay trễ nhất", 8, 9, 8, 11, """
select route_id as "Tuyến", time_point_id as "Mốc", stop_id as "Trạm", late_rate_pct as "% trễ",
       p90_delay_min as "P90 (phút)", n as "Số điểm đo"
from report_stop order by late_rate_pct desc limit 30""",
          desc="Mốc thời gian (time point) có ít nhất 500 điểm đo."),
    table(5, "Dồn xe: tuyến hay bị dồn nhất", 16, 9, 8, 11, """
select route_id as "Tuyến", bunching_rate_pct as "% lượt dồn xe", median_headway_ratio as "Giãn cách thực/lịch (trung vị)",
       n as "Số điểm đo"
from report_bunching order by bunching_rate_pct desc limit 20""",
          desc="Dồn xe: giãn cách thực tế dưới 25% giãn cách theo lịch (tuyến chạy theo giãn cách, standard_type = Headway)."),
    bars(6, "Thời tiết: tỷ lệ trễ trên 5 phút", 0, 20, 8, 9, """
select weather as "Thời tiết", late_rate_pct as "Tỷ lệ trễ" from report_weather order by late_rate_pct""", "Thời tiết",
         desc="Tuyết: snowfall > 0; mưa: lượng mưa ≥ 0,5 mm/giờ; còn lại khô ráo. Chỉ là mối liên quan, không chứng minh "
              "thời tiết là nguyên nhân (giờ cao điểm, mùa… cũng ảnh hưởng)."),
    bars(7, "Thời tiết theo giờ (ngày thường): tỷ lệ trễ trên 5 phút", 8, 20, 16, 9, """
select lpad(hour::text, 2, '0') || 'h' as "Giờ",
       max(late_rate_pct) filter (where weather = 'khô ráo') as "Khô ráo",
       max(late_rate_pct) filter (where weather = 'mưa') as "Mưa",
       max(late_rate_pct) filter (where weather = 'tuyết') as "Tuyết"
from report_weather_hour where day_type = 'ngày thường' group by hour order by hour""", "Giờ",
         desc="So sánh trong cùng khung giờ để bớt lẫn ảnh hưởng của giờ cao điểm. Ô trống: dưới 200 điểm đo."),
], "now-7d", "")

os.makedirs(OUT, exist_ok=True)
for name, d in (("realtime", realtime), ("replay", replay), ("reports", reports)):
    with open(os.path.join(OUT, name + ".json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    print("đã ghi", name + ".json", len(d["panels"]), "panel")
