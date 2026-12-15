"""Sinh file JSON của các dashboard Grafana từ SQL dễ đọc. Chạy: py infra/grafana/build_dashboards.py
Ra: infra/grafana/dashboards/realtime.json, reports.json (nạp vào cụm bằng infra/grafana/deploy.sh).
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
# Các bảng "lúc này" (15/12): mọi bảng lấy từ fleet_at(c) / open_alerts_at(c) (infra/sql/dashboard.sql), cùng nguồn với bản đồ và
# cảnh báo; c = giờ đang xem = view_window(...).t1 (trực tiếp: bây giờ; phát lại: giờ đang phát). NOW_T nhận WIN ở dưới.
NOW_T = "(select t1 from view_window(WIN_SQL))"
ALERTS = [  # mã, nhãn, màu
    ("route_abnormal", "Tuyến trễ bất thường", "red"),
    ("vehicle_late", "Xe trễ bất thường", "purple"),
    ("stationary", "Xe đứng yên", "yellow"),
    ("signal_lost", "Xe mất kết nối", "#f2f2f2"),  # nền bản đồ tối: trắng mới nổi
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
            "query": "select distinct route_id from stop_passage where scheduled_ts > now() - interval '7 days' order by 1",
            "definition": "tuyến có dữ liệu trong 7 ngày", "current": {"text": "1", "value": "1"}}


# ---------- Dashboard 1: thời gian thực / xem lại (theo "Mô tả chức năng", 14/12) ----------
# Bộ lọc (biến Grafana) -> mảng SQL; "All" gửi '__all'. Hàm SQL trong infra/sql/dashboard.sql.
# Phát lại (quyết định 14/12 tối): chọn mốc bắt đầu + tốc độ, giờ đang phát tự chạy tới hiện tại (play_clock trong SQL).
# Không dùng khung chọn thời gian của Grafana nữa (ẩn đi).
WIN = "to_timestamp(${play}), play_clock(${play}, ${t_start}, ${speed})"
SINCE = "(case when ${play} = 0 then now() else to_timestamp(${play}) end)"  # đầu cửa sổ cho danh sách tuyến/xe
NOW = NOW_T.replace("WIN_SQL", WIN)
FLEET = f"f as materialized (select * from fleet_at({NOW}))"
XE = "${xe:sqlstring}"  # mã xe đang mở ở khung chi tiết, đã bọc nháy an toàn; rỗng = chưa chọn
F_XE = f"{WIN}, array['__all'], array[{XE}], array['__all']"
DAY = f"now(), day_end((select t1 from view_window({WIN})))"  # cả ngày đang xem: bảng theo khung giờ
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
RT_DESC = ("Ô \"Phát lại từ\" = Trực tiếp: vị trí tại mốc dữ liệu đã đủ (chậm hơn bây giờ ~1–2 phút; lúc mới bật stream thì đứng ở mốc cũ tới khi đuổi kịp, để không có số liệu nửa vời), thống kê từ 0h hôm nay (giờ Boston). Chọn một mốc (giờ Boston) = "
           "phát lại: bản đồ hiện vị trí các xe tại giờ đang phát, giờ phát tự chạy theo tốc độ đã chọn (làm mới mỗi 10 giây); "
           "số trong ngày tính từ 0h của ngày đang phát tới giờ đang phát. Đuổi kịp hiện tại thì tự thành trực tiếp. Tải lại trang hoặc đổi "
           "tốc độ thì phát lại từ đầu mốc.")


def variables():
    multi = {"type": "query", "datasource": DS, "multi": True, "includeAll": True, "allValue": "'__all'",
             "current": {"text": ["All"], "value": ["$__all"]}, "sort": 0}
    return [
        # mốc phát lại (yêu cầu 15/12): 0h, 4h, 8h… giờ Boston trong 7 ngày qua, chỉ mốc có dữ liệu vị trí xe trong 4 tiếng
        # đó; mới nhất trước; giá trị = epoch giây, 0 = trực tiếp
        {"name": "play", "label": "Phát lại từ", "type": "query", "datasource": DS, "refresh": 1, "sort": 0,
         "definition": "Trực tiếp hoặc mốc 4 tiếng (giờ Boston) có dữ liệu, tối đa 7 ngày",
         "current": {"text": "Trực tiếp", "value": "0"},
         "query": """select * from (
  select 'Trực tiếp' as __text, 0::bigint as __value
  union all
  select to_char(b at time zone 'America/New_York', 'DD/MM HH24:MI'), extract(epoch from b)::bigint
  from generate_series(date_trunc('day', (now() - interval '7 days') at time zone 'America/New_York'),
                       now() at time zone 'America/New_York', interval '4 hours') l,
       lateral (select l at time zone 'America/New_York' as b) x
  where b >= now() - interval '7 days' and b < now()
    and exists (select 1 from vehicle_position p where p.ts >= b and p.ts < b + interval '4 hours')) u
order by __value = 0 desc, __value desc"""},
        {"name": "speed", "label": "Tốc độ", "type": "custom", "query": "1x : 1,10x : 10,30x : 30,60x : 60",
         "current": {"text": "1x", "value": "1"}},
        # lúc bắt đầu phát: chỉ tính lại khi tải trang hoặc đổi mốc/tốc độ (tên biến trong chú thích để Grafana coi là phụ thuộc)
        # xe đang mở ở khung "Chi tiết xe" (ẩn; bấm vào xe trên bản đồ thì đổi)
        {"name": "xe", "type": "textbox", "hide": 2, "query": "", "current": {"text": "", "value": ""}},
        {"name": "t_start", "type": "query", "datasource": DS, "refresh": 1, "hide": 2,
         "query": "select extract(epoch from now())::bigint /* $play $speed */", "definition": "lúc bắt đầu phát"},
        multi | {"name": "route", "label": "Tuyến", "refresh": 2, "definition": "tuyến có dữ liệu; ❗ = bất thường",
                 # ❗ khi TB trễ hiện tại của tuyến cao hơn mức TB các năm cùng giờ, cùng loại ngày trên 15 phút
                 "query": f"""with r as (select distinct route_id from stop_passage
                where scheduled_ts > {SINCE} - interval '1 day'),
     ab as (select route_id from open_alerts_at({NOW}) where kind = 'route_abnormal')
select route_id || case when route_id in (select route_id from ab) then '  ❗ Bất thường' else '' end as __text,
       route_id as __value
from r order by route_id in (select route_id from ab) desc, lpad(regexp_replace(route_id, '\\D', '', 'g'), 4, '0'), route_id"""},
        multi | {"name": "vehicle", "label": "Mã xe", "refresh": 2, "definition": "xe của các tuyến đang chọn",
                 "query": f"""select distinct vehicle_id from vehicle_position
where ts > {SINCE} - interval '30 minutes' and pick(array[$route]::text[], route_id)
order by 1"""},
        {"name": "status", "label": "Trạng thái", "type": "custom", "multi": True, "includeAll": True,
         "allValue": "'__all'", "current": {"text": ["All"], "value": ["$__all"]},
         "query": ",".join(f"{t} : {k}" for k, t, _ in STATUS)},
    ]


# "Lúc này" trong nhóm thống kê: đúng các xe đang hiện trên bản đồ sau khi lọc (map_points), số đo chính xác từ fleet_at.
NOW_SEL = f"""mp as materialized (select * from map_points({F_SEL})),
f as materialized (select * from fleet_at({NOW})),
n as (select f.*, mp.passed_stop, mp.passed_at from mp join f using (vehicle_id) where mp.status <> 'lost')"""


def stats_tables(pid, y):
    """3 bảng thống kê theo bộ lọc: theo xe, theo tuyến (số lúc này + số cộng dồn trong ngày), theo khung giờ (giờ Boston)."""
    day = """count(*) as cnt, phut(avg(delay_sec)) as tb, phut(min(delay_sec)) as mn, phut(max(delay_sec)) as mx"""
    heat = [{"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "basic"}},
            {"id": "thresholds", "value": {"mode": "absolute", "steps": [
                {"color": "blue", "value": None}, {"color": "green", "value": -5}, {"color": "orange", "value": 5},
                {"color": "red", "value": 10}]}}]
    cfg = {"defaults": {"custom": {"minWidth": 70}}, "overrides": [
        {"matcher": {"id": "byRegexp", "options": "(TB|Độ trễ) .*"}, "properties": heat},
        {"matcher": {"id": "byName", "options": "Trạm vừa qua"}, "properties": [{"id": "custom.width", "value": 260}]}]}
    desc = ("Theo bộ lọc Tuyến, Mã xe, Trạng thái đang chọn; để All là tất cả. \"Ngay lúc này\": các xe đang hiện trên bản đồ, độ trễ ở "
            "trạm mỗi xe vừa qua, tại giờ đang xem (trực tiếp hoặc giờ đang phát). \"Trong ngày\": cộng dồn mọi lượt xe qua trạm từ 0h "
            "của ngày đang xem tới giờ đang xem; lọc trạng thái theo trạng thái lúc xe qua từng trạm. ")
    return [
        panel(pid, "table", "Thống kê độ trễ theo xe", 0, y, 24, 10, f"""
with {NOW_SEL},
g as (select vehicle_id, {day}, string_agg(distinct route_id, ', ') as routes from delay_records({F_SEL}) group by 1)
select vehicle_id as "Xe", coalesce(n.route_id, g.routes) as "Tuyến", phut(n.delay_sec) as "Độ trễ lúc này (phút)",
       n.passed_stop as "Trạm vừa qua",
       to_char((n.passed_ts - make_interval(secs => n.delay_sec)) at time zone 'America/New_York', 'HH24:MI') as "Lịch",
       to_char(n.passed_ts at time zone 'America/New_York', 'HH24:MI') as "Qua lúc",
       g.tb as "TB trong ngày (phút)", g.mn as "Min trong ngày", g.mx as "Max trong ngày", g.cnt as "Bản ghi trong ngày"
from n full join g using (vehicle_id) order by n.delay_sec desc nulls last, g.tb desc nulls last""",
              desc=desc + "Một xe chỉ có một số đo lúc này. Để trống: xe không còn chạy, hoặc chưa qua trạm nào của chuyến hiện tại. "
                          "Tuyến: tuyến đang chạy; xe đã nghỉ thì liệt kê các tuyến đã chạy trong ngày.",
              options={"showHeader": True}, fieldConfig=cfg),
        panel(pid + 1, "table", "Thống kê độ trễ theo tuyến", 0, y + 10, 14, 10, f"""
with {NOW_SEL},
c as (select route_id, avg(delay_sec) as av, count(delay_sec) as co_do, count(*) as chay from n group by 1),
g as (select route_id, {day}, count(distinct vehicle_id) as xe from delay_records({F_SEL}) group by 1)
select route_id as "Tuyến", phut(c.av) as "TB các xe lúc này (phút)", coalesce(c.co_do, 0) as "Xe có số đo",
       coalesce(c.chay, 0) as "Xe đang chạy", g.tb as "TB trong ngày (phút)", g.mn as "Min trong ngày", g.mx as "Max trong ngày",
       g.xe as "Số xe trong ngày"
from c full join g using (route_id) order by c.av desc nulls last, g.tb desc nulls last""",
              desc=desc + "Xe có số đo: đã qua ít nhất một trạm của chuyến hiện tại, chỉ các xe này được tính vào TB các xe lúc này.",
              options={"showHeader": True}, fieldConfig=cfg),
        panel(pid + 2, "table", "Thống kê độ trễ theo khung giờ (giờ Boston)", 14, y + 10, 10, 10, f"""
select to_char(local_hour, 'DD/MM HH24"h"') as "Khung giờ", phut(avg(delay_sec)) as "TB (phút)", phut(min(delay_sec)) as "Min (phút)",
       phut(max(delay_sec)) as "Max (phút)", count(*) as "Bản ghi", count(distinct vehicle_id) as "Số xe"
from delay_records({F_SEL.replace(WIN, DAY)}) group by local_hour order by local_hour""",
              desc="Theo bộ lọc. Mọi khung giờ có dữ liệu của ngày đang xem, kể cả các giờ sau giờ đang phát. TB = tổng độ trễ của mọi lượt "
                   "xe qua trạm trong giờ đó chia cho số lượt (cột Bản ghi); lượt đến sớm mang dấu âm. Lượt thuộc khung giờ mà xe thực sự "
                   "qua trạm, không phải giờ theo lịch. Xe qua nhiều trạm thì góp nhiều lượt.", options={"showHeader": True}, fieldConfig=cfg),
    ]


def row(pid, title, y, collapsed=False, panels=()):
    return {"id": pid, "type": "row", "title": title, "collapsed": collapsed, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
            "panels": list(panels)}


def compare(pid, title, x, y, w, grp, label):
    """TB hiện tại (tất cả, đang lọc) so với TB năm ngoái và TB các năm đã batch, cùng tuyến/loại ngày/giờ.
    Ô TB hiện tại / đang lọc / năm ngoái: xanh nếu thấp hơn TB các năm, đỏ nếu cao hơn (cmp_style, cột ẩn _s_*)."""
    if grp == "total":
        sql = f"""select 'Tất cả' as "{label}", records as "Bản ghi", now_min as "TB hiện tại", last_year_min as "TB năm ngoái",
       all_years_min as "TB các năm", cmp_style(now_min, all_years_min) as "_s_now",
       cmp_style(last_year_min, all_years_min) as "_s_ly"
from compare_delay('total', {F_ALL})
union all
select 'Đang lọc', records, now_min, last_year_min, all_years_min, cmp_style(now_min, all_years_min),
       cmp_style(last_year_min, all_years_min)
from compare_delay('total', {F_SEL})"""
        styles = {"TB hiện tại": "_s_now", "TB năm ngoái": "_s_ly"}
    else:
        sql = f"""select a.key as "{label}", a.now_min as "TB hiện tại", f.now_min as "TB đang lọc", a.last_year_min as "TB năm ngoái",
       a.all_years_min as "TB các năm", cmp_style(a.now_min, a.all_years_min) as "_s_now",
       cmp_style(f.now_min, a.all_years_min) as "_s_flt", cmp_style(a.last_year_min, a.all_years_min) as "_s_ly"
from compare_delay('{grp}', {F_ALL}) a left join compare_delay('{grp}', {F_SEL}) f using (key)
order by a.sort_key"""
        styles = {"TB hiện tại": "_s_now", "TB đang lọc": "_s_flt", "TB năm ngoái": "_s_ly"}
    if grp == "hour":   # như bảng thống kê theo khung giờ: cả ngày đang xem
        sql = sql.replace(WIN, DAY)
    desc = ("Đơn vị: phút. Tính từ 0h của ngày đang xem tới giờ đang xem (theo khung giờ: cả ngày). TB hiện tại: mọi xe; TB đang lọc: chỉ các xe/tuyến/trạng thái đang chọn ở bộ lọc. "
            "Năm ngoái/các năm: TB độ trễ trong dữ liệu lịch sử MBTA (các năm đã batch), lấy cùng tuyến, "
            "cùng loại ngày (ngày thường/cuối tuần) và cùng giờ với từng bản ghi hiện tại rồi lấy trung bình, để so cùng "
            "điều kiện. Màu: xanh = thấp hơn (ít trễ hơn) TB các năm, đỏ = cao hơn; TB các năm để màu trắng. "
            "Cả hiện tại và lịch sử đều là độ trễ thực tế khi xe qua trạm (lịch sử MBTA chỉ đo ở các trạm mốc). "
            "Không có so sánh theo xe vì dữ liệu lịch sử không có mã xe.")
    overrides = [{"matcher": {"id": "byName", "options": f}, "properties": [{"id": "custom.styleField", "value": sf}]}
                 for f, sf in styles.items()]
    overrides.append({"matcher": {"id": "byRegexp", "options": "_s_.*"}, "properties": [{"id": "custom.hideFrom.viz", "value": True}]})
    return panel(pid, "table", title, x, y, w, 10, sql, desc=desc, options={"showHeader": True},
                 fieldConfig={"defaults": {"custom": {"minWidth": 50}}, "overrides": overrides})


def flag_layer(name, ref, color, halign):
    return {"type": "markers", "name": name, "tooltip": True, "filterData": {"id": "byRefId", "options": ref},
            "location": {"mode": "coords", "latitude": "latitude", "longitude": "longitude"},
            "config": {"showLegend": False, "style": {
                "size": {"fixed": 12}, "opacity": 1, "color": {"fixed": color},
                "symbol": {"mode": "fixed", "fixed": "img/icons/unicons/exclamation-circle.svg"},
                "symbolAlign": {"horizontal": halign, "vertical": "top"}}}}


MAP_SQL = f"""select lat as latitude, lon as longitude, vehicle_id as "Xe", route_id as "Tuyến",
       to_char(ts at time zone 'America/New_York', 'DD/MM HH24:MI:SS') as "Thời điểm (Boston)",
       delay_min as "Trễ (phút)", status_label(status) as "Trạng thái", note as "So với xe cùng tuyến",
       concat_ws(', ', case when abnormal then 'Trễ bất thường' end, case when stationary then 'Đứng yên' end) as "Cờ",
       passed_stop as "Trạm vừa qua", to_char(passed_at at time zone 'America/New_York', 'HH24:MI:SS') as "Qua lúc",
       next_stop as "Trạm kế tiếp (sắp tới)",
       -- tính từ thời điểm của vị trí xe đang hiện (dữ liệu trễ ~1 phút so với bây giờ), không từ bây giờ
       case when status = 'lost' then null
            when next_eta is null then 'chưa có dự đoán mới'
            when next_eta <= ts then 'sắp đến (dự kiến ' || to_char(next_eta at time zone 'America/New_York', 'HH24:MI') || ')'
            when next_eta < ts + interval '1 minute' then 'còn dưới 1 phút ('
                 || to_char(next_eta at time zone 'America/New_York', 'HH24:MI') || ')'
            else 'còn ' || round(extract(epoch from next_eta - ts) / 60) || ' phút ('
                 || to_char(next_eta at time zone 'America/New_York', 'HH24:MI') || ')' end as "Dự kiến đến trạm kế tiếp",
       status_code(status) as "Mã"
from map_points({F_SEL}) order by ts"""
FLAG_SQL = """select lat as latitude, lon as longitude, vehicle_id as "Xe", route_id as "Tuyến", alert as "Cảnh báo",
       detail as "Chi tiết" from map_flags('{k}', """ + F_SEL + ")"

y_stats = 47
# Nhóm "Data toàn cục" ngay dưới bản đồ (yêu cầu 15/12): biểu đồ theo thời gian phóng to bằng con lăn (zoom_chart).
# Biểu đồ các tuyến đang chọn: 7 ngày = khoảng phát lại; toàn mạng và cảnh báo: toàn bộ dữ liệu.
TREND_SQL = """select time_bucket('5 minutes', passed_ts) as time, avg(delay_sec) / 60 as "Trễ TB (phút)",
       max(delay_sec) / 60.0 as "Trễ lớn nhất (phút)", count(distinct trip_id) as "Số chuyến"
from stop_passage
where pick(array[$route]::text[], route_id) and passed_ts > now() - interval '7 days' and not first_sight
  and passed_ts < time_bucket('5 minutes', data_clock())  -- chỉ khung 5 phút đã đủ dữ liệu
  and scheduled_ts > now() - interval '7 days 6 hours'
group by 1 order by 1"""
ZOOM_JS = r"""
const S = __SERIES__;  // [{name, type: line|bar, color, axis, width, stack}]
const AX = __AXES__;   // tên trục tung trái, phải
const fmt = (v) => new Intl.DateTimeFormat('vi-VN', { timeZone: 'America/New_York', day: '2-digit', month: '2-digit',
  hour: '2-digit', minute: '2-digit', hour12: false }).format(new Date(v));
const frame = context.panel.data.series.find((f) => f.refId === 'A');
const col = (name) => { const f = frame && frame.fields.find((x) => x.name === name); return f ? Array.from(f.values) : []; };
const t = col('time');
// đường: đoạn không có dữ liệu (stream tắt) dài hơn 3 bước thì chèn điểm rỗng để đường bị ngắt, không nối thẳng qua
const step = t.length > 1 ? Math.min(...t.slice(1, 50).map((x, i) => x - t[i])) : 300e3;
const pts = (name, line) => {
  const v = col(name);
  const out = [];
  t.forEach((x, i) => {
    if (line && i > 0 && x - t[i - 1] > 3 * step) out.push([t[i - 1] + step, null]);
    out.push([x, v[i]]);
  });
  return out;
};
const cf = context.panel.data.series.find((f) => f.refId === 'B');
const clock = cf && cf.fields.length && cf.fields[0].values.length ? Array.from(cf.fields[0].values)[0] : null;
// giữ khung đang phóng to khi dashboard tự làm mới; mặc định: 24 giờ gần nhất
const last = t.length ? t[t.length - 1] : Date.now();
let zoom = { startValue: last - 24 * 3600e3, endValue: last };
const old = context.panel.chart.getOption();
if (old && old.dataZoom && old.dataZoom.length && old.dataZoom[0].startValue != null) {
  const z = old.dataZoom[0];
  const od = old.series && old.series[0] && old.series[0].data;
  // đang xem tới cuối thì cửa sổ trượt theo dữ liệu mới; đang xem đoạn cũ thì giữ nguyên
  const atEnd = z.endValue >= (od && od.length ? od[od.length - 1][0] : last) - 60e3;
  zoom = atEnd ? { startValue: last - (z.endValue - z.startValue), endValue: last } : { startValue: z.startValue, endValue: z.endValue };
}
const txt = { color: 'rgba(204, 204, 220, .85)' };
return {
  backgroundColor: 'transparent',
  animation: false,
  tooltip: {
    trigger: 'axis',
    formatter: (ps) => fmt(ps[0].value[0]) + ' (giờ Boston)<br/>' + ps.map((p) => p.marker + p.seriesName + ': '
      + (p.value[1] == null ? '–' : Math.round(p.value[1] * 10) / 10)).join('<br/>'),
  },
  legend: { bottom: 0, textStyle: txt },
  grid: { left: 50, right: 55, top: 25, bottom: 70 },
  xAxis: { type: 'time', axisLabel: { ...txt, formatter: (v) => fmt(v), hideOverlap: true } },
  yAxis: AX.map((a, i) => ({ type: 'value', name: a, nameTextStyle: txt, axisLabel: txt,
    splitLine: i ? { show: false } : { lineStyle: { color: 'rgba(204,204,220,.12)' } } })),
  dataZoom: [
    { type: 'inside', xAxisIndex: 0, filterMode: 'none', ...zoom },
    { type: 'slider', xAxisIndex: 0, filterMode: 'none', bottom: 28, height: 18, labelFormatter: (v) => fmt(v), textStyle: txt, ...zoom },
  ],
  series: S.map((s, i) => ({
    name: s.name, type: s.type, yAxisIndex: s.axis || 0, data: pts(s.name, s.type === 'line'), color: s.color, stack: s.stack,
    showSymbol: false, lineStyle: { width: s.width || 1.5 }, barMaxWidth: 6,
    markLine: i === 0 && clock ? { symbol: 'none', silent: true, data: [{ xAxis: clock }],
      lineStyle: { color: '#FADE2A', type: 'dashed', width: 1.5 }, label: { formatter: 'đang xem', color: '#FADE2A' } } : undefined,
  })),
};
""".strip()


def zoom_chart(pid, title, x, y, w, h, sql, series, axes, desc):
    """Biểu đồ theo thời gian, phóng to/thu nhỏ bằng con lăn (plugin Business Charts / ECharts, cài bằng infra/grafana/deploy.sh).
    sql: cột "time" + các cột trùng tên trong series. Vạch vàng "đang xem" = giờ bản đồ đang hiện (query B)."""
    js = (ZOOM_JS.replace("__SERIES__", json.dumps(series, ensure_ascii=False))
          .replace("__AXES__", json.dumps(axes, ensure_ascii=False)))
    p = panel(pid, "volkovlabs-echarts-panel", title, x, y, w, h, sql, desc=desc + GLOBAL_NOTE,
              options={"renderer": "canvas", "map": "none", "editorMode": "code", "editor": {"format": "auto"},
                       "themeEditor": {"name": "default", "config": "{}"}, "getOption": js})
    p["targets"].append(dict(target(f"select t1 as clock from view_window({WIN})"), refId="B"))
    return p


GLOBAL_NOTE = (" Con lăn để phóng to/thu nhỏ, kéo để dời, thanh trượt bên dưới; vạch vàng \"đang xem\" = giờ bản đồ đang hiện. "
               "Giờ Boston.")
NET_SQL = """select time_bucket('5 minutes', passed_ts) as time, avg(delay_sec) / 60 as "Trễ TB (phút)",
       100.0 * avg((delay_sec > 300)::int) as "% lượt qua trạm trễ trên 5 phút"
from stop_passage where not first_sight and passed_ts < time_bucket('5 minutes', data_clock()) group by 1 order by 1"""
# Cấu thành tổng số xe (15/12): bảng status_snapshot (ảnh chụp mỗi 5 phút, record_status_snapshot trong dashboard.sql),
# mỗi xe một trạng thái theo ưu tiên Mất kết nối > Trễ bất thường > Đứng yên > mức trễ
MIX = [("early", "#5794F2"), ("on_time", "#73BF69"), ("late", "#FF9830"), ("severe", "#F2495C"), ("abnormal", "#C4162A"),
       ("stationary", "#FADE2A"), ("lost", "#F2F2F2"), ("unknown", "#8E8E8E")]
MIX_LABEL = {k: t for k, t, _ in STATUS}
MIX_SQL = ("select ts as time, "
           + ", ".join(f"coalesce(max(n) filter (where status = '{k}'), 0) as \"{MIX_LABEL[k]}\"" for k, _ in MIX)
           + ",\n       max(n) filter (where status = 'route_abnormal') as \"Số tuyến bất thường\""
           + "\nfrom status_snapshot group by 1 order by 1")
LEGEND = ('<div style="text-align:center;font-size:15px">' + " &nbsp;·&nbsp; ".join(
    f'<span style="color:{c}">{m}</span> {t}' for m, c, t in [
        ("●", "#5794F2", "Sớm"), ("●", "#73BF69", "Đúng giờ"), ("●", "#FF9830", "Trễ nhẹ"),
        ("●", "#F2495C", "Trễ nghiêm trọng"), ("●", "#F2F2F2", "Mất kết nối"), ("●", "#8E8E8E", "Không rõ"),
        ("<b style=\"font-size:19px\">!</b>", "#F2495C", "Trễ bất thường"), ("<b style=\"font-size:19px\">!</b>", "#FADE2A", "Đứng yên")]) + "</div>")
realtime_panels = [
    panel(100, "stat", "Chế độ xem", 0, 0, 6, 4, f"""
select case when live then live_label() || case when ${{play}} > 0 then ' (đã phát tới hiện tại)' else '' end
            else 'Phát lại ${{speed}}x · đang ở ' || to_char(t1 at time zone 'America/New_York', 'DD/MM HH24:MI:SS') end as "Chế độ"
from view_window({WIN})""", desc=RT_DESC,
          options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^Chế độ$/", "values": False},
                   "colorMode": "none", "graphMode": "none", "textMode": "value", "justifyMode": "center",
                   "text": {"valueSize": 18}},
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
          desc="Số xe đang ở mỗi trạng thái tại thời điểm đang xem (trực tiếp: bây giờ; phát lại: giờ đang phát). "
               "Sớm: sớm hơn lịch trên 5 phút; Đúng giờ: ±5 phút; Trễ nhẹ: 5–10 phút; Trễ nghiêm trọng: trên 10 phút; "
               "Trễ bất thường: trễ trên 10 phút và hơn TB các xe khác cùng tuyến từ 15 phút (dưới 2 xe khác thì so với thường lệ các "
               "năm), liên tục 3 phút, xem bảng đối chiếu; Đứng yên: di chuyển dưới "
               "50 m trong 10 phút; Mất kết nối: không có vị trí mới quá 5 phút (ưu tiên hơn mọi trạng thái khác); "
               "Độ trễ là độ trễ thực tế tại trạm xe vừa qua; xe chưa qua trạm nào của chuyến tính là Đúng giờ. "
               "Không rõ: chuyến không có trong lịch (vd chuyến tăng cường). Một xe có thể vừa trễ nghiêm trọng vừa trễ bất thường/đứng yên.",
          options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                   "colorMode": "value", "graphMode": "none", "textMode": "value_and_name", "justifyMode": "center",
                   "orientation": "vertical", "text": {"titleSize": 13, "valueSize": 26}},
          fieldConfig={"defaults": {"color": {"mode": "fixed", "fixedColor": "text"}}, "overrides": [
              {"matcher": {"id": "byName", "options": t}, "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
              for _, t, c in STATUS]}),
    # chú giải: Geomap chỉ có chú giải theo ngưỡng số và tiêu đề không tô màu được, nên dùng panel chữ riêng
    {"id": 107, "type": "text", "title": "", "gridPos": {"x": 0, "y": 4, "w": 24, "h": 2}, "transparent": True,
     "options": {"mode": "html", "content": LEGEND}},
    panel(102, "geomap", "Bản đồ xe buýt", 0, 6, 16, 20, "",
          desc=RT_DESC + " Mỗi xe một điểm, tô màu theo trạng thái; điểm trắng là vị trí cuối của xe đang mất kết nối. "
                         "Dữ liệu vị trí chi tiết giữ 4 tuần.",
          fieldConfig={"defaults": {}, "overrides": [
              {"matcher": {"id": "byName", "options": "Mã"}, "properties": [{"id": k, "value": v} for k, v in CODE_FIELD.items()]},
              {"matcher": {"id": "byName", "options": "Xe"}, "properties": [{"id": "links", "value": [
                  {"title": "Xem chi tiết và lịch sử hành trình", "targetBlank": False,
                   "url": "/d/busdelay-realtime?${__url.params:exclude:var-xe}&var-xe=${__value.text}"}]}]}]},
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
    | {"targets": [target(MAP_SQL), dict(target(FLAG_SQL.replace("{k}", "vehicle_late")), refId="B"),
                   dict(target(FLAG_SQL.replace("{k}", "stationary")), refId="C")]},
    panel(109, "volkovlabs-echarts-panel", "Chi tiết xe", 16, 6, 8, 20, "",
          desc="Bấm vào một xe trên bản đồ để mở. Số liệu đang đọc giữ nguyên khi xe cập nhật vị trí; có số mới thì hiện nút Cập nhật. "
               "Đóng: nút ✕ hoặc bấm chỗ trống trên bản đồ. Lịch sử hành trình tính từ 0h của ngày đang xem tới giờ đang xem.",
          options={"renderer": "canvas", "map": "none", "editorMode": "code", "editor": {"format": "auto"},
                   "themeEditor": {"name": "default", "config": "{}"},
                   "getOption": open(os.path.join(os.path.dirname(__file__), "vehicle_panel.js"), encoding="utf-8").read()})
    | {"targets": [
        target(f"""select {XE} as xe, to_char(w.t1 at time zone 'America/New_York', 'DD/MM HH24:MI:SS') as at, m.*
from view_window({WIN}) w left join ({MAP_SQL.replace(F_SEL, F_XE).replace(" order by ts", "")} where {XE} <> '') m on true"""),
        dict(target(f"select * from vehicle_journey({XE}, {WIN})"), refId="B"),
        dict(target(f"select * from vehicle_events({XE}, {WIN})"), refId="C")]},
    row(140, "Data toàn cục (toàn bộ dữ liệu theo thời gian; con lăn để phóng to/thu nhỏ, kéo để dời; vạch vàng = giờ đang xem)", 26),
    zoom_chart(108, "Độ trễ thực tế theo thời gian – các tuyến đang chọn (5 phút, 7 ngày)", 0, 27, 24, 10, TREND_SQL,
               [{"name": "Trễ TB (phút)", "type": "line", "color": "#5794F2"},
                {"name": "Trễ lớn nhất (phút)", "type": "line", "color": "#F2495C", "width": 1},
                {"name": "Số chuyến", "type": "bar", "color": "rgba(115, 191, 105, .35)", "axis": 1}], ["phút", "số chuyến"],
               "Mỗi điểm là 5 phút: độ trễ thực tế trung bình và lớn nhất của các lượt xe qua trạm (tuyến đang chọn ở bộ lọc) "
               "và số chuyến có lượt qua trạm, trong 7 ngày (bằng khoảng phát lại). Phóng to một đoạn bất thường rồi chọn mốc "
               "gần nhất ở ô \"Phát lại từ\" để xem lại các xe trên bản đồ."),
    zoom_chart(8, "Độ trễ thực tế trung bình toàn mạng theo thời gian (5 phút, toàn bộ dữ liệu)", 0, 37, 12, 10, NET_SQL,
               [{"name": "Trễ TB (phút)", "type": "line", "color": "#5794F2"},
                {"name": "% lượt qua trạm trễ trên 5 phút", "type": "line", "color": "#FF9830", "axis": 1, "width": 1}],
               ["phút", "%"],
               "Mọi tuyến, mọi lượt xe qua trạm trong toàn bộ dữ liệu đang giữ (tối đa 4 tuần). Đường cam: tỷ lệ lượt qua trạm "
               "trễ trên 5 phút so với lịch (thay cho ô số \"Lượt qua trạm trễ trên 5 phút\" cũ)."),
    zoom_chart(13, "Cấu thành tổng số xe (và số tuyến bất thường) – mỗi 5 phút, toàn bộ dữ liệu", 12, 37, 12, 10, MIX_SQL,
               [{"name": MIX_LABEL[k], "type": "bar", "color": c, "stack": "xe"} for k, c in MIX]
               + [{"name": "Số tuyến bất thường", "type": "line", "color": "#B877D9", "axis": 1, "width": 2}],
               ["số xe", "số tuyến"],
               "Mỗi cột: số xe đang chạy tại mốc 5 phút đó, chia theo trạng thái như trên bản đồ; cột cao = tổng số xe. Mỗi xe "
               "chỉ tính một trạng thái, ưu tiên Mất kết nối > Trễ bất thường > Đứng yên > Trễ nghiêm trọng / Trễ nhẹ / Đúng "
               "giờ / Sớm; Không rõ = chuyến không có trong lịch. Đường tím (trục phải): số tuyến đang bị cảnh báo tuyến trễ "
               "bất thường. Ảnh chụp do stream và luồng tính bù ghi mỗi 5 phút (bảng status_snapshot)."),
    row(104, "Thống kê độ trễ theo bộ lọc", y_stats),
    *stats_tables(120, y_stats + 1),
    panel(12, "table", "Cảnh báo đang mở", 0, y_stats + 21, 24, 9, f"""
with mp as materialized (select * from map_points({F_SEL}))
select {ALERT_LABEL} as "Loại", route_id as "Tuyến", vehicle_id as "Xe",
       to_char(started_at at time zone 'America/New_York', 'DD/MM HH24:MI') as "Từ lúc",
       round(extract(epoch from {NOW} - started_at) / 60) as "Kéo dài (phút)", detail as "Chi tiết"
from open_alerts_at({NOW}) a
where a.vehicle_id in (select vehicle_id from mp) or a.kind = 'route_abnormal' and a.route_id in (select route_id from mp)
order by array_position(array[{', '.join(f"'{k}'" for k, _, _ in ALERTS)}], kind), started_at""",
          desc="Theo bộ lọc: chỉ các xe đang hiện trên bản đồ sau khi lọc, và các tuyến của những xe đó. Tại giờ đang xem: các cảnh báo đang mở, điều kiện và số liệu tính lại đúng tại giờ đó nên khớp với bản đồ và bảng "
               "đối chiếu bên dưới. Giờ Boston.",
          options={"showHeader": True},
          fieldConfig={"defaults": {}, "overrides": [
              {"matcher": {"id": "byName", "options": "Loại"},
               "properties": [{"id": "mappings", "value": ALERT_COLORS},
                              {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                              {"id": "custom.width", "value": 170}]},
              {"matcher": {"id": "byName", "options": "Chi tiết"}, "properties": [{"id": "custom.width", "value": 700}]}]}),
    panel(14, "table", "Đối chiếu trễ bất thường: từng xe so với các xe cùng tuyến (tại giờ đang xem)", 0, y_stats + 30, 24, 11, f"""
with {FLEET}, o as materialized (select * from open_alerts_at({NOW}) where kind = 'vehicle_late'),
mp as materialized (select * from map_points({F_SEL})),
rt as (select distinct route_id from mp where abnormal or not (pick(array[$route]::text[], '__none')
         and pick(array[$vehicle]::text[], '__none') and pick(array[$status]::text[], '__none')))
select f.route_id as "Tuyến", f.vehicle_id as "Xe", case when f.vehicle_id in (select vehicle_id from mp) then 'Có' else 'Chỉ để so' end as "Trong bộ lọc",
       phut(f.delay_sec) as "Trễ (phút)",
       coalesce(s.stop_name, f.stop_id) as "Trạm vừa qua", to_char(f.passed_ts at time zone 'America/New_York', 'HH24:MI') as "Qua lúc",
       case when f.delay_sec is null then 'Không: chưa qua trạm nào' else 'Có' end as "Tính vào TB tuyến",
       case f.ref_kind when 'others' then 'TB ' || f.n_other || ' xe khác cùng tuyến' when 'usual'
            then 'Thường lệ các năm (chỉ ' || f.n_other || ' xe khác)' end as "So với",
       phut(f.ref_sec) as "Mức so sánh (phút)", phut(f.delay_sec) - phut(f.ref_sec) as "Chênh (phút)",
       case when f.vehicle_id in (select subject from o) then 'Trễ bất thường'
            when f.is_late then 'Đủ điều kiện, chờ đủ 3 phút'
            when f.delay_sec is null then 'Chưa có số đo'
            when f.ref_kind is null then 'Không có gì để so'
            when f.delay_sec <= 600 then 'Không: trễ chưa quá 10 phút'
            else 'Không: chênh chưa tới 15 phút' end as "Kết luận"
from f join rt using (route_id) left join gtfs_stop s using (stop_id)
order by lpad(regexp_replace(f.route_id, '\\D', '', 'g'), 4, '0'), f.route_id, f.delay_sec desc nulls last""",
          desc="Để kiểm tra chéo. Cả ba bộ lọc để All: các tuyến đang có xe trễ bất thường. Có lọc: các tuyến của những xe khớp bộ lọc; xe "
               "khác cùng tuyến vẫn hiện (ghi \"Chỉ để so\") vì cần chúng mới kiểm tra được trung bình. Trễ bất thường = trễ trên 10 phút VÀ hơn mức so sánh từ 15 phút, liên tục 3 phút. Mức so "
               "sánh: TB các xe KHÁC cùng tuyến có số đo (không gồm chính xe đó); dưới 2 xe khác thì dùng mức thường lệ các năm. "
               "Xe mất kết nối không tính.",
          options={"showHeader": True},
          fieldConfig={"defaults": {}, "overrides": [
              {"matcher": {"id": "byName", "options": "Kết luận"}, "properties": [
                  {"id": "custom.width", "value": 230}, {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                  {"id": "mappings", "value": [{"type": "value", "options": {
                      "Trễ bất thường": {"color": "red", "index": 0}, "Đủ điều kiện, chờ đủ 3 phút": {"color": "orange", "index": 1}}}]}]},
              {"matcher": {"id": "byName", "options": "So với"}, "properties": [{"id": "custom.width", "value": 230}]},
              {"matcher": {"id": "byName", "options": "Tính vào TB tuyến"}, "properties": [{"id": "custom.width", "value": 190}]}]}),
    row(105, "So sánh độ trễ trung bình hiện tại với năm ngoái và trung bình các năm (phút; xanh = thấp hơn TB các năm, đỏ = cao hơn)", y_stats + 41),
    compare(130, "So sánh độ trễ trung bình: tổng hợp", 0, y_stats + 42, 8, "total", "Nhóm"),
    compare(131, "So sánh độ trễ trung bình theo tuyến", 8, y_stats + 42, 8, "route", "Tuyến"),
    compare(132, "So sánh độ trễ trung bình theo khung giờ (giờ Boston)", 16, y_stats + 42, 8, "hour", "Khung giờ"),
]
realtime = dashboard("busdelay-realtime", "Xe buýt MBTA – thời gian thực", realtime_panels, "now-24h", "10s", variables())
realtime["timezone"] = "America/New_York"  # giờ Boston, khớp giờ trong các bảng
# khung chọn thời gian của Grafana không dùng nữa (chọn mốc ở ô "Phát lại từ"; các biểu đồ tự phóng to bằng con lăn)
realtime["timepicker"] = {"hidden": True, "refresh_intervals": ["10s", "30s", "1m"]}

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
    bars(1, "Tỷ lệ điểm đo trễ trên 5 phút theo giờ trong ngày", 0, 9, 12, 9, """
select lpad(hour::text, 2, '0') || 'h' as "Giờ",
       max(late_rate_pct) filter (where day_type = 'ngày thường') as "Ngày thường",
       max(late_rate_pct) filter (where day_type = 'cuối tuần') as "Cuối tuần"
from report_hour group by hour order by hour""", "Giờ",
         desc="Theo giờ theo lịch (giờ Boston). Chỉ các điểm đo theo lịch (standard_type = Schedule)."),
    bars(2, "Xu hướng theo tháng: tỷ lệ trễ trên 5 phút", 12, 9, 12, 9, """
select to_char(month, 'YYYY-MM') as "Tháng", late_rate_pct as "Tỷ lệ trễ" from report_month order by month""", "Tháng"),
    table(3, "20 tuyến có tỷ lệ trễ cao nhất", 0, 18, 8, 11, """
select route_id as "Tuyến", late_rate_pct as "% trễ", median_delay_min as "Trung vị (phút)",
       p90_delay_min as "90% lượt trễ không quá (phút)", n as "Số điểm đo"
from report_route order by late_rate_pct desc limit 20""",
          desc="P90 = 90% số lượt đo có độ trễ không quá giá trị này (chỉ 10% lượt trễ hơn); cho biết lúc tệ thì trễ tới đâu, điều mà trung bình hay trung vị không thấy."),
    table(4, "Điểm nghẽn: mốc thời gian hay trễ nhất", 8, 18, 8, 11, """
select route_id as "Tuyến", time_point_id as "Mốc", stop_id as "Trạm", late_rate_pct as "% trễ",
       p90_delay_min as "90% lượt trễ không quá (phút)", n as "Số điểm đo"
from report_stop order by late_rate_pct desc limit 30""",
          desc="Mốc thời gian (time point) = trạm mốc MBTA dùng để đo đúng giờ; chỉ các mốc có ít nhất 500 điểm đo. P90 = 90% số lượt đo có độ trễ không quá giá trị này (chỉ 10% lượt trễ hơn); cho biết lúc tệ thì trễ tới đâu, điều mà trung bình hay trung vị không thấy."),
    table(5, "Dồn xe: tuyến hay có xe sau bám sát xe trước nhất", 16, 18, 8, 11, """
select route_id as "Tuyến", bunching_rate_pct as "% lượt xe tới quá sát xe trước",
       median_headway_ratio as "Khoảng cách thực tế / kế hoạch (trung vị)",
       n as "Số điểm đo"
from report_bunching order by bunching_rate_pct desc limit 20""",
          desc="Tuyến chạy dày được MBTA quản lý theo khoảng cách giữa 2 xe liên tiếp (vd cứ 8 phút một xe) thay vì giờ "
               "cố định. Dồn xe = xe sau tới trạm quá sát xe trước: khoảng cách thực tế dưới 1/4 khoảng cách kế hoạch (vd kế "
               "hoạch 8 phút mà xe sau tới chỉ 2 phút sau xe trước). Hệ quả: 2 xe đi liền nhau, sau đó là một khoảng trống "
               "dài khiến khách chờ lâu. Cột khoảng cách thực tế / kế hoạch: 1 = đúng kế hoạch, càng nhỏ càng sát nhau."),
    bars(7, "Tỷ lệ lượt xe trễ trên 5 phút theo khung giờ trong ngày, chia theo thời tiết (ngày thường, gộp 2020–2026)",
         0, 0, 24, 9, """
select lpad(hour::text, 2, '0') || 'h' as "Giờ",
       max(late_rate_pct) filter (where weather = 'khô ráo') as "Khô ráo",
       max(late_rate_pct) filter (where weather = 'mưa') as "Mưa",
       max(late_rate_pct) filter (where weather = 'tuyết') as "Tuyết"
from report_weather_hour where day_type = 'ngày thường' group by hour order by hour""", "Giờ",
         desc="Gộp mọi năm đã batch (2020–2026) rồi chia theo giờ, nên mỗi ô (giờ × thời tiết) đủ nhiều điểm đo, kể cả "
              "tuyết. So sánh trong cùng khung giờ để bớt lẫn ảnh hưởng của giờ cao điểm. Tuyết: có tuyết rơi trong giờ đó; "
              "mưa: lượng mưa ≥ 0,5 mm/giờ; còn lại khô ráo. Chỉ là mối liên quan, không chứng minh thời tiết là nguyên nhân."),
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
                                                                    "spanNulls": True}},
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
    row(55, "Báo cáo về độ trễ khác", 21),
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
