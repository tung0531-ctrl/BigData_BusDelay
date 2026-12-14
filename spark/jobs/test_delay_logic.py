"""Test logic tính độ trễ (delay_logic.py) bằng dữ liệu tự dựng. Chạy trên cụm: sh spark/submit.sh test_delay_logic.py"""
import json
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Row

import delay_logic as L

spark = SparkSession.builder.getOrCreate()
utc = lambda *a: int(datetime(*a, tzinfo=timezone.utc).timestamp())  # noqa: E731
RAW = "fetched_at long, feed_ts long, event_ts long, entity_key string, entity string"  # giống payload của forwarder


def tu(trip, start_date, stus, rel=None, ts=None, route="1", vehicle="y1"):
    e = {"id": trip, "trip_update": {"timestamp": ts, "vehicle": {"id": vehicle}, "stop_time_update": stus,
                                     "trip": {"trip_id": trip, "route_id": route, "direction_id": 0,
                                              "start_date": start_date, "schedule_relationship": rel}}}
    return Row(fetched_at=(ts or 0) * 1000 + 500, feed_ts=None, event_ts=ts * 1000 if ts else None,
               entity_key=trip, entity=json.dumps(e))


stop_times = spark.createDataFrame([
    ("T1", 21, 19 * 3600 + 39 * 60, 19 * 3600 + 39 * 60),   # ví dụ thật trong báo cáo: lịch 19:39
    ("T2", 1, 3600, 3660),                                   # trạm đầu: đến 01:00, đi 01:01
    ("T3", 7, 25 * 3600 + 600, 25 * 3600 + 600),             # qua nửa đêm: 25:10 của ngày 10/12
    ("T4", 3, 36000, 36000),
    ("T5", 4, 8 * 3600, 8 * 3600),                           # mùa hè (EDT, UTC-4): 08:00
    ("T6", 9, 36000, 36000),
    ("T7", 4, 36000, 36000), ("T7", 5, 36120, 36120),
], "trip_id string, stop_sequence int, arrival_sec int, departure_sec int")

raw = spark.createDataFrame([
    # 19:44:40 giờ Boston ngày 10/12 = 00:44:40 UTC ngày 11/12 -> +340 giây (late)
    tu("T1", "20261210", [{"stop_sequence": 21, "stop_id": "1876", "arrival": {"time": utc(2026, 12, 11, 0, 44, 40)}}],
       ts=utc(2026, 12, 11, 0, 40, 0)),
    # chỉ có giờ đi 01:02 -> so với giờ đi theo lịch 01:01 -> +60
    tu("T2", "20261210", [{"stop_sequence": 1, "stop_id": "a", "departure": {"time": utc(2026, 12, 10, 6, 2, 0)}}],
       ts=utc(2026, 12, 10, 5, 50, 0)),
    # 25:10 ngày 10/12 = 01:10 ngày 11/12 giờ Boston = 06:10 UTC; dự đoán 06:15 -> +300 (on_time, đúng ngưỡng)
    tu("T3", "20261210", [{"stop_sequence": 7, "stop_id": "b", "arrival": {"time": utc(2026, 12, 11, 6, 15, 0)}}],
       ts=utc(2026, 12, 11, 6, 0, 0)),
    # chuyến bị hủy: bỏ
    tu("T4", "20261210", [{"stop_sequence": 3, "stop_id": "c", "arrival": {"time": utc(2026, 12, 10, 15, 0, 0)}}],
       rel="CANCELED", ts=utc(2026, 12, 10, 14, 0, 0)),
    # mùa hè: 08:00 EDT = 12:00 UTC; dự đoán 11:53 -> -420 (early: sớm trên 5 phút)
    tu("T5", "20260715", [{"stop_sequence": 4, "stop_id": "d", "arrival": {"time": utc(2026, 7, 15, 11, 53, 0)}}],
       ts=utc(2026, 7, 15, 11, 50, 0)),
    # trạm SKIPPED đứng trước: bỏ qua, lấy trạm 9 -> 10:00 EST = 15:00 UTC, dự đoán 15:11 -> +660 (severe)
    tu("T6", "20261210", [{"stop_sequence": 8, "stop_id": "e", "schedule_relationship": "SKIPPED"},
                          {"stop_sequence": 9, "stop_id": "f", "arrival": {"time": utc(2026, 12, 10, 15, 11, 0)}}],
       ts=utc(2026, 12, 10, 15, 0, 0)),
    # xe đang đỗ ở trạm 4 (giờ đến 15:00:30 đã qua lúc bản tin 15:01): trạm kế tiếp là 5 -> lịch 10:02 EST = 15:02 UTC,
    # dự đoán 15:03 -> +60
    tu("T7", "20261210", [{"stop_sequence": 4, "stop_id": "g", "arrival": {"time": utc(2026, 12, 10, 15, 0, 30)},
                           "departure": {"time": utc(2026, 12, 10, 15, 1, 20)}},
                          {"stop_sequence": 5, "stop_id": "h", "arrival": {"time": utc(2026, 12, 10, 15, 3, 0)}}],
       ts=utc(2026, 12, 10, 15, 1, 0)),
    # không có trạm nào còn giờ dự đoán: bỏ
    tu("T1", "20261210", [{"stop_sequence": 21, "stop_id": "1876", "schedule_relationship": "SKIPPED"}],
       ts=utc(2026, 12, 11, 0, 41, 0)),
], RAW)

got = {r.trip_id: r for r in L.trip_delays(raw, stop_times).collect()}
assert set(got) == {"T1", "T2", "T3", "T5", "T6", "T7"}, sorted(got)
expect = {"T1": (340, "late", "1876"), "T2": (60, "on_time", "a"), "T3": (300, "on_time", "b"),
          "T5": (-420, "early", "d"), "T6": (660, "severe", "f"), "T7": (60, "on_time", "h")}
for t, (d, lvl, stop) in expect.items():
    assert (got[t].delay_sec, got[t].delay_level, got[t].stop_id) == (d, lvl, stop), (t, got[t])
assert got["T1"].scheduled_ts == datetime(2026, 12, 11, 0, 39, 0), got["T1"].scheduled_ts  # session tz = UTC
print("trip_delays: OK", {t: got[t].delay_sec for t in sorted(got)})

# Cửa sổ 1 phút: chuyến A có 2 bản tin (lấy cái mới nhất = 200), chuyến B 700
delays = spark.createDataFrame([
    (datetime(2026, 12, 11, 10, 0, 10), "R", "A", 100), (datetime(2026, 12, 11, 10, 0, 50), "R", "A", 200),
    (datetime(2026, 12, 11, 10, 0, 30), "R", "B", 700), (datetime(2026, 12, 11, 10, 1, 5), "R", "A", 50),
], "ts timestamp, route_id string, trip_id string, delay_sec int")
rm = {(r.bucket, r.route_id): r for r in L.route_minute(delays).collect()}
r0 = rm[(datetime(2026, 12, 11, 10, 0), "R")]
assert (r0.trips, r0.avg_delay_sec, r0.max_delay_sec, r0.late_trips, r0.severe_trips) == (2, 450.0, 700, 1, 1), r0
assert rm[(datetime(2026, 12, 11, 10, 1), "R")].trips == 1
print("route_minute: OK")

vp = {"id": "y9", "vehicle": {"timestamp": utc(2026, 12, 11, 1, 0, 0), "current_status": "STOPPED_AT", "stop_id": "s",
                              "current_stop_sequence": 3, "position": {"latitude": 42.3, "longitude": -71.1, "bearing": 90},
                              "trip": {"trip_id": "T1", "route_id": "1", "direction_id": 1, "start_date": "20261210"},
                              "vehicle": {"id": "y9"}}}
p = L.positions(spark.createDataFrame([Row(fetched_at=utc(2026, 12, 11, 1, 0, 5) * 1000, feed_ts=None,
                                           event_ts=utc(2026, 12, 11, 1, 0, 0) * 1000, entity_key="y9",
                                           entity=json.dumps(vp))], RAW)).first()
assert (p.vehicle_id, p.route_id, p.lat, p.direction_id, p.ts, p.start_date) == \
    ("y9", "1", 42.3, 1, datetime(2026, 12, 11, 1, 0), "20261210"), p
print("positions: OK")

# Chỉ giữ chuyến đang chạy: T1 có vị trí 30 giây trước bản tin -> giữ; T2 có vị trí nhưng 10 phút trước -> bỏ;
# T6 không có vị trí nào (chuyến sắp chạy) -> bỏ
d = spark.createDataFrame([
    (datetime(2026, 12, 11, 0, 40, 0), "T1", 340), (datetime(2026, 12, 10, 5, 50, 0), "T2", 60),
    (datetime(2026, 12, 10, 15, 0, 0), "T6", 660), (datetime(2026, 12, 11, 0, 40, 0), "T1", 340),
], "ts timestamp, trip_id string, delay_sec int")
pos = spark.createDataFrame([
    (datetime(2026, 12, 11, 0, 39, 30), "T1"), (datetime(2026, 12, 11, 0, 39, 50), "T1"),
    (datetime(2026, 12, 10, 5, 40, 0), "T2"),
], "ts timestamp, trip_id string")
kept = L.current_trips(d, pos).collect()
assert sorted(r.trip_id for r in kept) == ["T1", "T1"], kept  # 2 dòng vào = 2 dòng ra: không nhân bản theo số vị trí
print("current_trips: OK")

# Thời điểm qua trạm -> độ trễ thực tế. Chuyến P1 ngày 10/12 (EST, UTC-5): trạm 1 đi 08:00, trạm 2 đến 08:05,
# trạm 3 đến 08:10, trạm 4 đến 08:15 (giờ Boston)
st = spark.createDataFrame([("P1", 1, 8 * 3600, 8 * 3600 + 60, "a"), ("P1", 2, 8 * 3600 + 300, 8 * 3600 + 300, "b"),
                            ("P1", 3, 8 * 3600 + 600, 8 * 3600 + 600, "c"), ("P1", 4, 8 * 3600 + 900, 8 * 3600 + 900, "d")],
                           "trip_id string, stop_sequence int, arrival_sec int, departure_sec int, sched_stop_id string")
b = lambda h, m, s=0: datetime(2026, 12, 10, h + 5, m, s)  # noqa: E731  giờ Boston -> UTC
vp_rows = spark.createDataFrame([
    (b(7, 55), "P1", "R", 0, "y1", "20261210", "STOPPED_AT", 1),     # chờ ở bến đầu: không tính
    (b(8, 2), "P1", "R", 0, "y1", "20261210", "IN_TRANSIT_TO", 2),   # rời bến lúc 08:02 -> trạm 1 trễ 60 s (lịch đi 08:01)
    (b(8, 8), "P1", "R", 0, "y1", "20261210", "STOPPED_AT", 2),      # trạm 2 lúc 08:08 (nhưng có lần sớm hơn 08:07 bên dưới)
    (b(8, 7), "P1", "R", 0, "y1", "20261210", "STOPPED_AT", 3),      # trạm 3 lúc 08:07 -> sớm 180 s; trạm 2 qua lúc 08:07 -> trễ 120 s
    (b(8, 20), "P1", "R", 0, "y1", "20261210", "IN_TRANSIT_TO", 4),  # trạm 3 qua lúc 08:20 (muộn hơn 08:07, nơi ghi bỏ)
    (b(8, 30), "X9", "R", 0, "y2", "20261210", "STOPPED_AT", 5),     # chuyến không có trong lịch: bỏ
], "ts timestamp, trip_id string, route_id string, direction_id short, vehicle_id string, start_date string,"
   " current_status string, current_stop_sequence int")
ps = L.stop_passages(vp_rows, st).collect()
first = {}
for r in ps:  # nơi ghi giữ lần sớm nhất cho mỗi trạm
    if r.stop_sequence not in first or r.passed_ts < first[r.stop_sequence].passed_ts:
        first[r.stop_sequence] = r
assert {k: (v.delay_sec, v.stop_id) for k, v in first.items()} == {1: (60, "a"), 2: (120, "b"), 3: (-180, "c")}, first
assert first[2].scheduled_ts == b(8, 5) and all(r.trip_id == "P1" for r in ps), ps
print("stop_passages: OK", {k: v.delay_sec for k, v in sorted(first.items())})

assert L.service_dates(datetime(2026, 12, 11, 3, 0, tzinfo=timezone.utc)) == ["20261209", "20261210", "20261211"]
# parse_raw: dòng file bộ thu -> cùng kết quả như bản tin forwarder gửi Kafka (luồng tính bù dùng)
line = ('{"fetched_at":1797224210.943,"feed_ts":1797224208,"entity":{"id":"y3111","vehicle":{"position":'
        '{"latitude":42.39,"longitude":-71.03,"bearing":234},"timestamp":1797224206,"trip":{"trip_id":"T1","route_id":"116",'
        '"direction_id":1,"start_date":"20261213"},"vehicle":{"id":"y3111"},"current_status":"IN_TRANSIT_TO",'
        '"current_stop_sequence":23}}}')
pr = L.positions(L.parse_raw(spark.createDataFrame([(line,), ("không phải json",)], "value string"), "vehicle")).collect()
assert len(pr) == 1 and pr[0].vehicle_id == "y3111" and pr[0].trip_id == "T1" and pr[0].current_stop_sequence == 23, pr
assert pr[0].ts == datetime.fromtimestamp(1797224206, timezone.utc).replace(tzinfo=None) and pr[0].start_date == "20261213", pr
print("parse_raw: OK")

print("ALL TESTS PASSED")
spark.stop()
