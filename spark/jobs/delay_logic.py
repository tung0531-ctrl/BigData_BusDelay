"""Logic tính độ trễ, dùng chung cho job streaming và job test (chỉ dùng DataFrame API, không UDF).

Độ trễ THỰC TẾ (quyết định 14/12, dùng cho mọi số liệu độ trễ): stop_passages
- độ trễ = thời điểm xe thực sự qua trạm - giờ theo lịch của trạm đó; âm = sớm.
- Lúc qua trạm, từ vị trí xe (~20 giây/lần): "STOPPED_AT k" -> đến trạm k; "đang tới trạm k" (IN_TRANSIT_TO/INCOMING_AT)
  -> trạm k-1 đã qua. Trạm đầu (k = 1) chỉ tính lúc rời bến (xe có thể đứng chờ ở bến đầu rất lâu), so với giờ đi
  theo lịch, như dữ liệu lịch sử MBTA. Mỗi trạm lấy lần quan sát sớm nhất (bảng stop_passage giữ giá trị nhỏ nhất).
- Sai số ~20 giây (nhịp tải vị trí); một lần tải nhảy qua 2 trạm thì trạm bị nhảy không có số đo.

Độ trễ DỰ ĐOÁN (chỉ hiển thị trong khung thông tin khi trỏ chuột, và cho các kiểm tra "chuyến đang có dự đoán"): trip_delays
- độ trễ = giờ dự đoán đến trạm kế tiếp - giờ theo lịch tại trạm đó.
- Trạm kế tiếp: phần tử đầu tiên của stop_time_update có giờ dự đoán, không SKIPPED và giờ dự đoán (giờ đến, không có
  thì giờ đi) còn sau thời điểm bản tin. MBTA vẫn liệt kê trạm xe đang đỗ/vừa qua (giờ đến đã qua): bỏ, để "trạm kế
  tiếp" là trạm xe sắp tới (sửa 15/12: trước đó 65% xe hiện trạm đang đỗ, 32% hiện "0 phút").
  Chỉ có giờ đi (trạm đầu tuyến) thì so với giờ đi theo lịch.
- Ghép lịch theo trip_id + stop_sequence; ngày giờ đầy đủ = nửa đêm ngày khai thác (start_date, giờ Boston) + số giây.
- Chuyến CANCELED / ADDED không có độ trễ.
- Mức (quyết định 14/12): early < -300 giây (sớm trên 5 phút); on_time -300..300; late 300..600; severe > 600.
"""
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

PAYLOAD_DDL = ("payload struct<fetched_at:long, feed_ts:long, event_ts:long, entity_key:string, entity:string>")
VP_DDL = ("vehicle struct<timestamp:long, stop_id:string, current_status:string, current_stop_sequence:int,"
          " occupancy_status:string, position:struct<latitude:double, longitude:double, bearing:double>,"
          " trip:struct<trip_id:string, route_id:string, direction_id:int, start_date:string,"
          " schedule_relationship:string>, vehicle:struct<id:string, label:string>>")
TU_DDL = ("trip_update struct<timestamp:long, trip:struct<trip_id:string, route_id:string, direction_id:int,"
          " start_date:string, schedule_relationship:string>, vehicle:struct<id:string>,"
          " stop_time_update:array<struct<stop_sequence:int, stop_id:string, schedule_relationship:string,"
          " arrival:struct<time:long>, departure:struct<time:long>>>>")
EARLY, LATE, SEVERE = -300, 300, 600
TZ = "America/New_York"


# Cột ghi vào TimescaleDB, dùng chung cho job streaming và job tính bù (catchup.py)
POS_COLS = ["ts", "vehicle_id", "trip_id", "route_id", "direction_id", "lat", "lon", "bearing", "current_status",
            "stop_id", "current_stop_sequence", "occupancy_status", "fetched_at"]
DELAY_COLS = ["ts", "trip_id", "route_id", "direction_id", "vehicle_id", "stop_id", "stop_sequence", "scheduled_ts",
              "predicted_ts", "delay_sec", "delay_level", "fetched_at"]
PASS_COLS = ["trip_id", "stop_sequence", "scheduled_ts", "stop_id", "route_id", "direction_id", "vehicle_id",
             "passed_ts", "delay_sec"]
_PASS_KEY = "trip_id, stop_sequence, scheduled_ts"
# Trong một lô có thể có nhiều lần quan sát cùng một trạm: lấy lần sớm nhất; đã có trong bảng thì chỉ thay khi sớm hơn
PASS_SQL = (f"INSERT INTO stop_passage ({', '.join(PASS_COLS)}) SELECT DISTINCT ON ({_PASS_KEY}) {', '.join(PASS_COLS)} "
            f"FROM stg_stop_passage ORDER BY {_PASS_KEY}, passed_ts ON CONFLICT ({_PASS_KEY}) DO UPDATE SET "
            "passed_ts = EXCLUDED.passed_ts, delay_sec = EXCLUDED.delay_sec, vehicle_id = EXCLUDED.vehicle_id "
            "WHERE EXCLUDED.passed_ts < stop_passage.passed_ts")
ROUTE_COLS = ["bucket", "route_id", "trips", "avg_delay_sec", "max_delay_sec", "late_trips", "severe_trips"]


def parse_kafka(df):
    """Bản tin Kafka (JSON kèm schema do forwarder gửi) -> các cột payload."""
    return df.select(F.from_json(F.col("value").cast("string"), PAYLOAD_DDL).alias("m")).select("m.payload.*")


def parse_raw(lines, body):
    """Dòng của file bộ thu ({"fetched_at": giây, "feed_ts": giây, "entity": {...}}; cột `value`) -> các cột giống
    payload forwarder gửi Kafka (parse_kafka). body: "vehicle" hoặc "trip_update" (chứa timestamp của bản tin).
    Khai báo entity là chuỗi: Spark giữ nguyên đoạn JSON gốc."""
    r = lines.select(F.from_json("value", "fetched_at double, feed_ts long, entity string").alias("r")).select("r.*")
    ts = F.get_json_object("entity", f"$.{body}.timestamp").cast("long")
    return r.where(F.col("entity").isNotNull()).select(
        (F.col("fetched_at") * 1000).cast("long").alias("fetched_at"), (F.col("feed_ts") * 1000).alias("feed_ts"),
        (ts * 1000).alias("event_ts"), F.lit(None).cast("string").alias("entity_key"), "entity")


def event_time(raw):
    """Thời điểm của bản tin; thiếu thì dùng lúc tải về."""
    return F.timestamp_millis(F.coalesce(raw.event_ts, raw.fetched_at))


def positions(raw):
    v = raw.select(event_time(raw).alias("ts"), F.timestamp_millis("fetched_at").alias("fetched_at"),
                   F.from_json("entity", VP_DDL).alias("e")).select("ts", "fetched_at", "e.vehicle.*")
    return v.select(
        "ts", F.col("vehicle.id").alias("vehicle_id"), F.col("trip.trip_id").alias("trip_id"),
        F.col("trip.route_id").alias("route_id"), F.col("trip.direction_id").cast("short").alias("direction_id"),
        F.col("position.latitude").alias("lat"), F.col("position.longitude").alias("lon"),
        F.col("position.bearing").cast("float").alias("bearing"), "current_status", "stop_id",
        "current_stop_sequence", "occupancy_status", "fetched_at", F.col("trip.start_date").alias("start_date"),
    ).where(F.col("vehicle_id").isNotNull())


def delay_level(col):
    return (F.when(col < EARLY, "early").when(col <= LATE, "on_time")
            .when(col <= SEVERE, "late").otherwise("severe"))


def trip_delays(raw, stop_times):
    """TripUpdates + lịch (trip_id, stop_sequence, arrival_sec, departure_sec) -> độ trễ tại trạm kế tiếp."""
    t = raw.select(event_time(raw).alias("ts"), F.timestamp_millis("fetched_at").alias("fetched_at"),
                   F.from_json("entity", TU_DDL).alias("e")).select("ts", "fetched_at", "e.trip_update.*")
    t = t.where(F.coalesce(F.col("trip.schedule_relationship"), F.lit("SCHEDULED")) == "SCHEDULED")
    nxt = F.filter("stop_time_update", lambda s: (
        (F.coalesce(s.schedule_relationship, F.lit("SCHEDULED")) != "SKIPPED")
        & (F.coalesce(s.arrival.time, s.departure.time) > F.unix_seconds("ts"))))
    t = t.select(
        "ts", "fetched_at", F.col("trip.trip_id").alias("trip_id"), F.col("trip.route_id").alias("route_id"),
        F.col("trip.direction_id").cast("short").alias("direction_id"), F.col("vehicle.id").alias("vehicle_id"),
        # try_element_at: mảng rỗng (mọi trạm còn lại đều SKIPPED) -> null; element_at báo lỗi ở chế độ ANSI của Spark 4
        F.col("trip.start_date").alias("start_date"), F.try_element_at(nxt, F.lit(1)).alias("n"),
    ).where(F.col("n").isNotNull())
    t = t.select("*", F.col("n.stop_sequence").alias("stop_sequence"), F.col("n.stop_id").alias("stop_id"),
                 F.col("n.arrival.time").isNull().alias("by_departure"),
                 F.coalesce("n.arrival.time", "n.departure.time").alias("pred_epoch")).drop("n")
    j = t.join(stop_times, ["trip_id", "stop_sequence"])
    sched_sec = F.when(F.col("by_departure"), F.coalesce("departure_sec", "arrival_sec")) \
        .otherwise(F.coalesce("arrival_sec", "departure_sec"))
    sched_epoch = service_midnight() + sched_sec
    d = (F.col("pred_epoch") - sched_epoch).cast("int")
    return j.select(
        "ts", "trip_id", "route_id", "direction_id", "vehicle_id", "stop_id", "stop_sequence",
        F.timestamp_seconds(sched_epoch).alias("scheduled_ts"), F.timestamp_seconds("pred_epoch").alias("predicted_ts"),
        d.alias("delay_sec"), delay_level(d).alias("delay_level"), "fetched_at",
    ).where(F.col("delay_sec").isNotNull())


def service_midnight():
    """Nửa đêm ngày khai thác (cột start_date, yyyyMMdd) theo giờ Boston, dạng epoch giây:
    12:00 trưa giờ Boston - 12 giờ (đúng cả ngày đổi giờ mùa hè)."""
    noon = F.to_utc_timestamp(F.to_timestamp(F.concat(F.col("start_date"), F.lit(" 12:00:00")),
                                             "yyyyMMdd HH:mm:ss"), TZ)
    return F.unix_seconds(noon) - 43200


def stop_passages(positions, stop_times):
    """Vị trí xe + lịch -> thời điểm xe qua trạm và độ trễ thực tế (mỗi vị trí cho 1–2 ứng viên, xem đầu file).
    stop_times cần cột sched_stop_id. Có thể ra nhiều dòng cho cùng trạm: nơi ghi giữ lần sớm nhất."""
    k = F.col("current_stop_sequence")
    cand = F.array_compact(F.array(F.when((F.col("current_status") == "STOPPED_AT") & (k > 1), k),
                                   F.when(k > 1, k - 1)))
    p = (positions.where(F.col("trip_id").isNotNull() & F.col("start_date").isNotNull())
         .select("ts", "trip_id", "route_id", "direction_id", "vehicle_id", "start_date",
                 F.explode(cand).alias("stop_sequence")))
    j = p.join(stop_times, ["trip_id", "stop_sequence"])
    sched_sec = F.when(F.col("stop_sequence") == 1, F.coalesce("departure_sec", "arrival_sec")) \
        .otherwise(F.coalesce("arrival_sec", "departure_sec"))
    sched_epoch = service_midnight() + sched_sec
    d = (F.unix_seconds("ts") - sched_epoch).cast("int")
    return j.select(
        "trip_id", "stop_sequence", F.timestamp_seconds(sched_epoch).alias("scheduled_ts"),
        F.col("sched_stop_id").alias("stop_id"), "route_id", "direction_id", "vehicle_id",
        F.col("ts").alias("passed_ts"), d.alias("delay_sec"),
    ).where(F.abs("delay_sec") < 4 * 3600)  # lệch quá 4 giờ: gán chuyến sai, bỏ


def current_trips(delays, positions):
    """Chỉ giữ độ trễ của chuyến xe ĐANG CHẠY: có vị trí xe trên đúng chuyến đó trong khoảng [ts - 90 giây, ts + 30 giây].
    TripUpdates có cả các chuyến sắp chạy đã gán xe; bỏ chúng để thống nhất với dashboard (một xe một chuyến).
    Nối bán phần (leftsemi) theo trip_id: không nhân bản dòng, không cần mã xe (TripUpdates hay thiếu mã xe).
    Khi chạy streaming, cả hai phía phải có watermark trên ts."""
    p = positions.select(F.col("trip_id").alias("p_trip_id"), F.col("ts").alias("p_ts"))
    cond = ((delays.trip_id == p.p_trip_id)
            & (p.p_ts >= delays.ts - F.expr("INTERVAL 90 SECONDS"))
            & (p.p_ts <= delays.ts + F.expr("INTERVAL 30 SECONDS")))
    return delays.join(p, cond, "leftsemi")


def route_minute(delays):
    """Mỗi phút: độ trễ mới nhất của từng chuyến, rồi gộp theo tuyến. Cần watermark trên ts khi chạy streaming."""
    per_trip = (delays.groupBy(F.window("ts", "1 minute"), "route_id", "trip_id")
                .agg(F.max_by("delay_sec", "ts").alias("delay_sec")))
    per_route = (per_trip.groupBy(F.window(F.window_time("window"), "1 minute"), "route_id")
                 .agg(F.count("*").cast("int").alias("trips"), F.avg("delay_sec").alias("avg_delay_sec"),
                      F.max("delay_sec").alias("max_delay_sec"),
                      F.sum((F.col("delay_sec") > LATE).cast("int")).cast("int").alias("late_trips"),
                      F.sum((F.col("delay_sec") > SEVERE).cast("int")).cast("int").alias("severe_trips")))
    return per_route.select(F.col("window.start").alias("bucket"), "route_id", "trips", "avg_delay_sec",
                            "max_delay_sec", "late_trips", "severe_trips")


def service_dates(now=None):
    """Hôm qua, hôm nay, ngày mai theo giờ Boston (yyyyMMdd). Chuyến qua nửa đêm thuộc ngày khai thác trước."""
    now = now or datetime.now(timezone.utc)
    boston = now - timedelta(hours=5)  # shortcut: lệch 1 giờ khi mùa hè (EDT) không làm lọt ngày nào vì lấy cả ±1 ngày
    return [(boston + timedelta(days=k)).strftime("%Y%m%d") for k in (-1, 0, 1)]


def active_stop_times(spark, gtfs_path, dates):
    """Lịch các chuyến xe buýt chạy trong những ngày khai thác `dates` (đủ nhỏ để broadcast)."""
    routes = spark.read.parquet(f"{gtfs_path}/routes").where("route_type = '3'").select("route_id")
    cal = spark.read.parquet(f"{gtfs_path}/calendar")
    cd = spark.read.parquet(f"{gtfs_path}/calendar_dates")
    services = None
    for d in dates:
        wd = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"][
            datetime.strptime(d, "%Y%m%d").weekday()]
        base = cal.where((F.col("start_date") <= d) & (F.col("end_date") >= d) & (F.col(wd) == "1")).select("service_id")
        added = cd.where((F.col("date") == d) & (F.col("exception_type") == "1")).select("service_id")
        removed = cd.where((F.col("date") == d) & (F.col("exception_type") == "2")).select("service_id")
        s = base.union(added).subtract(removed)
        services = s if services is None else services.union(s)
    trips = (spark.read.parquet(f"{gtfs_path}/trips").join(routes, "route_id")
             .join(services.distinct(), "service_id").select("trip_id").distinct())
    return (spark.read.parquet(f"{gtfs_path}/stop_times").join(trips, "trip_id")
            .select("trip_id", "stop_sequence", "arrival_sec", "departure_sec", F.col("stop_id").alias("sched_stop_id")))


def latest_gtfs(spark):
    """Thư mục phiên bản GTFS mới nhất đã nạp đủ (có _SUCCESS_ALL)."""
    jvm = spark._jvm
    root = jvm.org.apache.hadoop.fs.Path("s3a://gtfs/")
    fs = root.getFileSystem(spark._jsc.hadoopConfiguration())
    ok = sorted(s.getPath().toString() for s in fs.listStatus(root)
                if s.getPath().getName().startswith("published=")
                and fs.exists(jvm.org.apache.hadoop.fs.Path(s.getPath().toString() + "/_SUCCESS_ALL")))
    if not ok:
        raise RuntimeError("Chưa có lịch chạy GTFS trong MinIO: chạy job gtfs_load.py trước")
    return ok[-1]
