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


# ---------- Các panel cũ (giữ tạm theo yêu cầu 14/12, chờ chủ dự án duyệt bỏ): nằm trong hàng thu gọn cuối dashboard ----------
legacy = [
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
    panel(9, "timeseries", "Độ trễ theo thời gian – các tuyến đang chọn", 12, 33, 12, 9, """
select bucket as time, sum(avg_delay_sec * trips) / sum(trips) / 60 as "Trễ TB (phút)",
       max(max_delay_sec) / 60.0 as "Trễ lớn nhất (phút)", sum(trips) as "Số chuyến"
from route_delay_1m where pick(array[$route]::text[], route_id) and $__timeFilter(bucket) group by bucket order by bucket""", fmt="time_series",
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
]

# ---------- Dashboard 1: thời gian thực / xem lại (theo "Mô tả chức năng", 14/12) ----------
# Bộ lọc (biến Grafana) -> mảng SQL; "All" gửi '__all'. Hàm SQL trong infra/sql/dashboard.sql.
WIN = "$__timeFrom(), $__timeTo()"
F_ALL = f"{WIN}, array['__all'], array['__all'], array['__all']"
F_SEL = f"{WIN}, array[$route]::text[], array[$vehicle]::text[], array[$status]::text[]"
STATUS = [  # mã trạng thái, nhãn, màu (mã 0–5 tô màu điểm trên bản đồ; 2 cờ hiện bằng biểu tượng ❗)
    ("early", "Sớm", "blue"), ("on_time", "Đúng giờ", "green"), ("late", "Trễ nhẹ", "orange"),
    ("severe", "Trễ nghiêm trọng", "red"), ("abnormal", "Trễ bất thường", "dark-red"), ("stationary", "Đứng yên", "yellow"),
    ("lost", "Mất kết nối", "#f2f2f2"), ("unknown", "Không rõ", "#8e8e8e"),
]
CODE_FIELD = {  # status_code(): 0 sớm, 1 đúng giờ, 2 trễ nhẹ, 3 trễ nghiêm trọng, 4 không rõ, 5 mất kết nối
    "thresholds": {"mode": "absolute", "steps": [
        {"color": "blue", "value": None}, {"color": "green", "value": 1}, {"color": "orange", "value": 2},
        {"color": "red", "value": 3}, {"color": "#8e8e8e", "value": 4}, {"color": "#f2f2f2", "value": 5}]},
    "color": {"mode": "thresholds"},
}
RT_DESC = ("Mốc kết thúc là \"now\" = xem trực tiếp: vị trí hiện tại, thống kê từ 0h hôm nay. Chọn 2 mốc thời gian "
           "(góc trên bên phải; giờ Boston) = xem lại: vệt đường đi của các xe đang lọc trong khoảng đó.")


def variables():
    multi = {"type": "query", "datasource": DS, "multi": True, "includeAll": True, "allValue": "'__all'",
             "current": {"text": ["All"], "value": ["$__all"]}, "sort": 0}
    return [
        multi | {"name": "route", "label": "Tuyến", "refresh": 2, "definition": "tuyến có dữ liệu; ❗ = bất thường",
                 # ❗ khi TB trễ hiện tại của tuyến cao hơn mức TB các năm cùng giờ, cùng loại ngày trên 15 phút
                 "query": """with r as (select distinct route_id from route_delay_1m
                where bucket > $__timeFrom()::timestamptz - interval '1 day' and bucket <= $__timeTo()::timestamptz),
     ab as (select route_id from alert where kind = 'route_abnormal' and ended_at is null
            and updated_at > now() - interval '5 minutes')
select route_id || case when route_id in (select route_id from ab) then '  ❗ Bất thường' else '' end as __text,
       route_id as __value
from r order by route_id in (select route_id from ab) desc, lpad(regexp_replace(route_id, '\\D', '', 'g'), 4, '0'), route_id"""},
        multi | {"name": "vehicle", "label": "Mã xe", "refresh": 2, "definition": "xe của các tuyến đang chọn",
                 "query": """select distinct vehicle_id from vehicle_position
where ts > $__timeFrom()::timestamptz - interval '30 minutes' and ts <= $__timeTo()::timestamptz
  and pick(array[$route]::text[], route_id)
order by 1"""},
        {"name": "status", "label": "Trạng thái", "type": "custom", "multi": True, "includeAll": True,
         "allValue": "'__all'", "current": {"text": ["All"], "value": ["$__all"]},
         "query": ",".join(f"{t} : {k}" for k, t, _ in STATUS)},
    ]


def stats_tables(pid, y, sel, note):
    """3 bảng min/max/TB độ trễ (phút): theo xe, theo tuyến, theo khung giờ (giờ Boston)."""
    cols = """round((avg(delay_sec) / 60)::numeric, 2) as "TB (phút)", round((min(delay_sec) / 60)::numeric, 1) as "Min (phút)",
       round((max(delay_sec) / 60)::numeric, 1) as "Max (phút)", count(*) as "Bản ghi\""""
    src = f"from delay_records({sel})"
    color = {"defaults": {"custom": {"minWidth": 50}}, "overrides": [{"matcher": {"id": "byName", "options": "TB (phút)"}, "properties": [
        {"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
        {"id": "thresholds", "value": {"mode": "absolute", "steps": [
            {"color": "blue", "value": None}, {"color": "green", "value": -5}, {"color": "orange", "value": 5},
            {"color": "red", "value": 10}]}}]}]}
    desc = ("Độ trễ dự đoán tại trạm kế tiếp của các chuyến đang chạy (bản ghi ~20 giây/lần), trong cửa sổ đang xem "
            "(trực tiếp: từ 0h hôm nay; xem lại: khoảng đã chọn). " + note)
    return [
        panel(pid, "table", "Theo xe", 0, y, 8, 10, f"""
select vehicle_id as "Xe", {cols}, string_agg(distinct route_id, ', ') as "Tuyến"
{src} group by vehicle_id order by "TB (phút)" desc""", desc=desc, options={"showHeader": True}, fieldConfig=color),
        panel(pid + 1, "table", "Theo tuyến", 8, y, 8, 10, f"""
select route_id as "Tuyến", {cols}, count(distinct vehicle_id) as "Số xe"
{src} group by route_id order by "TB (phút)" desc""", desc=desc, options={"showHeader": True}, fieldConfig=color),
        panel(pid + 2, "table", "Theo khung giờ (giờ Boston)", 16, y, 8, 10, f"""
select to_char(local_hour, 'DD/MM HH24"h"') as "Khung giờ", {cols}, count(distinct vehicle_id) as "Số xe"
{src} group by local_hour order by local_hour""", desc=desc, options={"showHeader": True}, fieldConfig=color),
    ]


def row(pid, title, y, collapsed=False, panels=()):
    return {"id": pid, "type": "row", "title": title, "collapsed": collapsed, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
            "panels": list(panels)}


def compare(pid, title, x, y, w, grp, label):
    """TB hiện tại (tất cả, đang lọc) so với TB năm ngoái và TB các năm đã batch, cùng tuyến/loại ngày/giờ."""
    if grp == "total":
        sql = f"""select 'Tất cả' as "{label}", records as "Bản ghi", now_min as "TB hiện tại", last_year_min as "TB năm ngoái",
       all_years_min as "TB các năm", round(now_min - all_years_min, 2) as "Lệch so với các năm"
from compare_delay('total', {F_ALL})
union all
select 'Đang lọc', records, now_min, last_year_min, all_years_min, round(now_min - all_years_min, 2)
from compare_delay('total', {F_SEL})"""
    else:
        sql = f"""select a.key as "{label}", a.now_min as "TB hiện tại", f.now_min as "TB đang lọc", a.last_year_min as "TB năm ngoái",
       a.all_years_min as "TB các năm", round(a.now_min - a.all_years_min, 2) as "Lệch so với các năm"
from compare_delay('{grp}', {F_ALL}) a left join compare_delay('{grp}', {F_SEL}) f using (key)
order by a.sort_key"""
    desc = ("Đơn vị: phút. Năm ngoái/các năm: TB độ trễ trong dữ liệu lịch sử MBTA (các năm đã batch), lấy cùng tuyến, "
            "cùng loại ngày (ngày thường/cuối tuần) và cùng giờ với từng bản ghi hiện tại rồi lấy trung bình, để so cùng "
            "điều kiện. Lưu ý: hiện tại là độ trễ dự đoán tại trạm kế tiếp, lịch sử là độ trễ thực tế tại các mốc "
            "thời gian. Không có so sánh theo xe vì dữ liệu lịch sử không có mã xe.")
    return panel(pid, "table", title, x, y, w, 10, sql, desc=desc, options={"showHeader": True},
                 fieldConfig={"defaults": {"custom": {"minWidth": 50}}, "overrides": [{"matcher": {"id": "byName", "options": "Lệch so với các năm"},
                     "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                                    {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                                        {"color": "green", "value": None}, {"color": "orange", "value": 2},
                                        {"color": "red", "value": 5}]}}]}]})


def flag_layer(name, ref, color, halign):
    return {"type": "markers", "name": name, "tooltip": True, "filterData": {"id": "byRefId", "options": ref},
            "location": {"mode": "coords", "latitude": "latitude", "longitude": "longitude"},
            "config": {"showLegend": False, "style": {
                "size": {"fixed": 12}, "opacity": 1, "color": {"fixed": color},
                "symbol": {"mode": "fixed", "fixed": "img/icons/unicons/exclamation-circle.svg"},
                "symbolAlign": {"horizontal": halign, "vertical": "top"}}}}


MAP_SQL = f"""select lat as latitude, lon as longitude, vehicle_id as "Xe", route_id as "Tuyến",
       to_char(ts at time zone 'America/New_York', 'DD/MM HH24:MI:SS') as "Thời điểm (Boston)",
       delay_min as "Trễ (phút)", status_label(status) as "Trạng thái",
       concat_ws(', ', case when abnormal then 'Trễ bất thường' end, case when stationary then 'Đứng yên' end) as "Cờ",
       stop_id as "Trạm kế tiếp", status_code(status) as "Mã"
from map_points({F_SEL}) order by ts"""
FLAG_SQL = """select lat as latitude, lon as longitude, vehicle_id as "Xe", route_id as "Tuyến", alert as "Cảnh báo",
       detail as "Chi tiết" from map_flags('{k}', """ + F_SEL + ")"

y_stats = 25
realtime_panels = [
    panel(100, "stat", "Chế độ xem", 0, 0, 6, 4, f"""
select case when live then 'Trực tiếp' else 'Xem lại ' || to_char(t0 at time zone 'America/New_York', 'DD/MM HH24:MI')
       || ' – ' || to_char(t1 at time zone 'America/New_York', 'DD/MM HH24:MI') end as "Chế độ"
from view_window({WIN})""", desc=RT_DESC,
          options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^Chế độ$/", "values": False},
                   "colorMode": "none", "graphMode": "none", "textMode": "value", "justifyMode": "center",
                   "text": {"valueSize": 22}},
          fieldConfig={"defaults": {}, "overrides": []}),
    panel(101, "stat", "Số xe theo trạng thái (theo bộ lọc)", 6, 0, 18, 4, f"""
select count(distinct vehicle_id) filter (where status = 'early') as "Sớm",
       count(distinct vehicle_id) filter (where status = 'on_time') as "Đúng giờ",
       count(distinct vehicle_id) filter (where status = 'late') as "Trễ nhẹ",
       count(distinct vehicle_id) filter (where status = 'severe') as "Trễ nghiêm trọng",
       count(distinct vehicle_id) filter (where abnormal) as "Trễ bất thường",
       count(distinct vehicle_id) filter (where stationary) as "Đứng yên",
       count(distinct vehicle_id) filter (where status = 'lost') as "Mất kết nối",
       count(distinct vehicle_id) filter (where status = 'unknown') as "Không rõ"
from map_points({F_SEL})""",
          desc="Trực tiếp: số xe đang ở mỗi trạng thái. Xem lại: số xe từng ở trạng thái đó trong khoảng đã chọn. "
               "Sớm: sớm hơn lịch trên 5 phút; Đúng giờ: ±5 phút; Trễ nhẹ: 5–10 phút; Trễ nghiêm trọng: trên 10 phút; "
               "Trễ bất thường: trễ hơn TB các xe khác cùng tuyến trên 15 phút (liên tục 3 phút); Đứng yên: di chuyển dưới "
               "50 m trong 10 phút; Mất kết nối: không có vị trí mới quá 5 phút (ưu tiên hơn mọi trạng thái khác); "
               "Không rõ: chuyến chưa có dự đoán. Một xe có thể vừa trễ nghiêm trọng vừa trễ bất thường/đứng yên.",
          options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                   "colorMode": "value", "graphMode": "none", "textMode": "value_and_name", "justifyMode": "center",
                   "orientation": "vertical", "text": {"titleSize": 13, "valueSize": 26}},
          fieldConfig={"defaults": {"color": {"mode": "fixed", "fixedColor": "text"}}, "overrides": [
              {"matcher": {"id": "byName", "options": t}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
              for _, t, c in STATUS]}),
    # chú giải Geomap chỉ hiện theo ngưỡng số, nên tắt và ghi chú màu ngay trong tiêu đề
    panel(102, "geomap", "Bản đồ xe buýt — 🔵 sớm · 🟢 đúng giờ · 🟠 trễ nhẹ · 🔴 trễ nghiêm trọng · ⚪ mất kết nối · "
                         "🔘 không rõ · ❗đỏ trễ bất thường · ❗vàng đứng yên", 0, 4, 24, 20, "",
          desc=RT_DESC + " Xem lại: mỗi xe tối đa ~60 điểm trong khoảng (lấy mẫu đều), tô màu theo trạng thái tại thời điểm "
                         "đó; ❗ đặt ở vị trí lúc cảnh báo bắt đầu; điểm trắng là vị trí cuối trước khi mất kết nối. Dữ liệu "
                         "chi tiết giữ 4 tuần.",
          fieldConfig={"defaults": {}, "overrides": [
              {"matcher": {"id": "byName", "options": "Mã"}, "properties": [{"id": k, "value": v} for k, v in CODE_FIELD.items()]}]},
          options={"view": {"id": "coords", "lat": 42.34, "lon": -71.08, "zoom": 11, "allLayers": True},
                   "controls": {"showZoom": True, "mouseWheelZoom": True, "showScale": True},
                   "basemap": {"type": "default", "name": "Nền bản đồ"}, "tooltip": {"mode": "details"},
                   "layers": [
                       {"type": "markers", "name": "Xe buýt", "tooltip": True, "filterData": {"id": "byRefId", "options": "A"},
                        "location": {"mode": "coords", "latitude": "latitude", "longitude": "longitude"},
                        "config": {"showLegend": False, "style": {"size": {"fixed": 6}, "opacity": 0.9,
                                                                 "color": {"field": "Mã", "fixed": "green"}}}},
                       flag_layer("Trễ bất thường", "B", "red", "right"),
                       flag_layer("Đứng yên", "C", "yellow", "left")]})
    | {"targets": [target(MAP_SQL), dict(target(FLAG_SQL.format(k="vehicle_late")), refId="B"),
                   dict(target(FLAG_SQL.format(k="stationary")), refId="C")]},
    row(103, "Thống kê độ trễ — tất cả xe, tuyến (không theo bộ lọc)", y_stats),
    *stats_tables(110, y_stats + 1, F_ALL, "Bảng này tính cho mọi đối tượng, kể cả không được chọn trong bộ lọc."),
    row(104, "Thống kê độ trễ — theo bộ lọc đang chọn (tuyến, mã xe, trạng thái)", y_stats + 11),
    *stats_tables(120, y_stats + 12, F_SEL, "Chỉ các đối tượng đang chọn trong bộ lọc; lọc trạng thái theo trạng thái "
                                            "tại thời điểm của từng bản ghi."),
    row(105, "So sánh với năm ngoái và trung bình các năm đã batch (phút)", y_stats + 22),
    compare(130, "Tổng", 0, y_stats + 23, 6, "total", "Nhóm"),
    compare(131, "Theo tuyến", 6, y_stats + 23, 9, "route", "Tuyến"),
    compare(132, "Theo khung giờ (giờ Boston)", 15, y_stats + 23, 9, "hour", "Khung giờ"),
]
# panel cũ: dời xuống dưới cùng, trong hàng thu gọn
y_legacy = y_stats + 33
dy = y_legacy + 1 - min(p["gridPos"]["y"] for p in legacy)
for p in legacy:
    p["gridPos"]["y"] += dy
realtime_panels.append(row(106, "Các bảng phân tích cũ (giữ tạm, chờ duyệt)", y_legacy, collapsed=True, panels=legacy))
realtime = dashboard("busdelay-realtime", "Xe buýt MBTA – thời gian thực", realtime_panels, "now-1h", "30s", variables())
realtime["timezone"] = "America/New_York"  # chọn mốc thời gian theo giờ Boston, khớp giờ trong các bảng

# ---------- Dashboard 2 cũ (phát lại hành trình): đã gộp vào chế độ "xem lại" của dashboard thời gian thực ----------
# ---------- Dashboard: báo cáo định kỳ (bảng report_* do Spark Batch ghi; dữ liệu lịch sử MBTA 2025–2026) ----------
def bars(pid, title, x, y, w, h, sql, xfield, unit="percent", desc=""):
    return panel(pid, "barchart", title, x, y, w, h, sql, desc=desc,
                 fieldConfig={"defaults": {"unit": unit, "custom": {"fillOpacity": 80}}, "overrides": []},
                 options={"xField": xfield, "orientation": "auto", "showValue": "never", "barWidth": 0.8,
                          "legend": {"showLegend": True, "displayMode": "list", "placement": "bottom"}})


def table(pid, title, x, y, w, h, sql, desc=""):
    return panel(pid, "table", title, x, y, w, h, sql, desc=desc, options={"showHeader": True},
                 fieldConfig={"defaults": {}, "overrides": []})


reports_old = [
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
]

# Nhóm biểu đồ theo tác nhân thời tiết (bảng report_weather_month, Spark Batch; quyết định 14/12)
FACTORS = [("Bình thường", "green"), ("Mưa", "blue"), ("Tuyết", "#e0e0e0"), ("Nóng", "orange"), ("Lạnh", "purple"),
           ("Gió mạnh", "yellow")]
FACTOR_COLORS = [{"matcher": {"id": "byName", "options": f}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
                 for f, c in FACTORS]
WEATHER_NOTE = ("Tác nhân theo từng giờ (Open-Meteo, Boston): Mưa ≥ 0,5 mm/giờ; Tuyết > 0 cm/giờ; Nóng ≥ 30°C; Lạnh ≤ −10°C; "
                "Gió mạnh ≥ 40 km/h; Bình thường = không có tác nhân nào. Một giờ có thể thuộc nhiều tác nhân. Chỉ hiện ô có "
                "từ 200 điểm đo. Năm 2020–2021 chịu ảnh hưởng COVID (ít chuyến, ít khách). Mối liên quan, không chứng minh "
                "nguyên nhân.")


def trend(pid, title, x, col, unit):
    return panel(pid, "timeseries", title, x, 11, 12, 10, f"""
select make_date(year, month, 1)::timestamp as time, factor as metric, {col} as value
from report_weather_month where n >= 200 order by 1""", fmt="time_series", desc=WEATHER_NOTE,
                 fieldConfig={"defaults": {"unit": unit, "custom": {"lineWidth": 2, "pointSize": 4, "showPoints": "always",
                                                                    "spanNulls": False}},
                              "overrides": FACTOR_COLORS})


reports_panels = [
    row(50, "Phân tích từng năm (chọn năm ở biến Năm)", 0),
    panel(51, "barchart", "Năm $year: độ trễ trung bình theo tháng, theo tác nhân thời tiết (phút)", 0, 1, 24, 9, """
select 'T' || month as "Tháng", """ + ",\n       ".join(
        f"max(avg_delay_min) filter (where factor = '{f}') as \"{f}\"" for f, _ in FACTORS) + """
from report_weather_month where year = $year and n >= 200 group by month order by month""", desc=WEATHER_NOTE,
          fieldConfig={"defaults": {"unit": "none", "decimals": 2, "custom": {"fillOpacity": 85}}, "overrides": FACTOR_COLORS},
          options={"xField": "Tháng", "orientation": "vertical", "showValue": "never", "barWidth": 0.85, "groupWidth": 0.8,
                   "legend": {"showLegend": True, "displayMode": "list", "placement": "bottom"},
                   "tooltip": {"mode": "multi"}}),
    row(52, "Phân tích xu hướng (mọi năm đã batch, theo tháng)", 10),
    trend(53, "Xu hướng độ trễ trung bình theo tác nhân thời tiết (phút)", 0, "avg_delay_min", "none"),
    trend(54, "Xu hướng tỷ lệ trễ trên 5 phút theo tác nhân thời tiết", 12, "late_rate_pct", "percent"),
    row(55, "Báo cáo khác (giữ tạm, chờ duyệt)", 21),
]
for p in reports_old:
    p["gridPos"]["y"] += 22
reports = dashboard("busdelay-reports", "Xe buýt MBTA – báo cáo định kỳ", reports_panels + reports_old, "now-7y", "", [
    {"name": "year", "label": "Năm", "type": "query", "datasource": DS, "refresh": 1, "sort": 0,
     "query": "select distinct year from report_weather_month order by 1 desc", "definition": "các năm đã batch"}])

os.makedirs(OUT, exist_ok=True)
for name, d in (("realtime", realtime), ("reports", reports)):
    with open(os.path.join(OUT, name + ".json"), "w", encoding="utf-8", newline="\n") as f:
        json.dump(d, f, ensure_ascii=False, indent=1)
    print("đã ghi", name + ".json", len(d["panels"]), "panel")
