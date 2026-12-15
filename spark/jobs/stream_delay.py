"""Spark Structured Streaming: Kafka -> độ trễ xe buýt -> TimescaleDB. Chạy suốt phiên realtime (Deployment spark-streaming).

Bốn luồng ghi, mỗi lô ~20 giây:
- vehicle_position: vị trí xe (bỏ trùng theo vehicle_id + ts).
- stop_passage: thời điểm xe thực sự qua trạm và độ trễ THỰC TẾ (delay_logic.stop_passages); mọi số liệu độ trễ
  trên dashboard và cảnh báo dùng bảng này (quyết định 14/12). Mỗi trạm giữ lần quan sát sớm nhất.
- delay_event: độ trễ DỰ ĐOÁN tại trạm kế tiếp (chỉ hiện trong khung thông tin khi trỏ chuột) của các chuyến ĐANG CHẠY (bỏ trùng theo trip_id + ts).
- route_delay_1m: mỗi phút, độ trễ mới nhất của từng chuyến đang chạy rồi gộp theo tuyến (có watermark).
Chuyến đang chạy = có vị trí xe trên đúng chuyến đó quanh thời điểm bản tin (nối bán phần giữa hai luồng,
xem delay_logic.current_trips); TripUpdates có cả các chuyến sắp chạy, nay bị loại.
Ghi bằng upsert qua bảng tạm stg_*, nên chạy lại một lô không sinh dòng trùng.
Khi mọi luồng đã xử lý hết dữ liệu tới một mốc, gọi hàm SQL advance_ready(mốc): đánh giá cảnh báo tới đó rồi công bố mốc cho
dashboard (bảng stream_progress; định nghĩa trong busdelay_schema.sql). Đang đuổi kịp thì chưa đánh giá, kịp rồi đánh giá bù.
Tiến độ (offset Kafka, trạng thái cửa sổ) lưu ở s3a://checkpoints/stream_delay/, khởi động lại thì chạy tiếp.
Lịch chạy: phiên bản GTFS mới nhất trong MinIO, các chuyến xe buýt của hôm qua/hôm nay/ngày mai (giờ Boston).
"""
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

import delay_logic as L

JDBC = "jdbc:postgresql://timescaledb.busdelay.svc:5432/busdelay"
USER, PASSWORD = "busdelay", os.environ["PGPASSWORD"]
CHECKPOINT = "s3a://checkpoints/stream_delay"
WATERMARK = "2 minutes"
TRIGGER = "20 seconds"
SETTLE = 30   # giây

PARTITIONS = 4
spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", str(PARTITIONS))
# Không broadcast bảng lịch (~1 triệu dòng): broadcast bị dựng lại ở mọi lô cho mọi truy vấn và từng làm executor hết RAM.
# Thay vào đó bảng lịch được chia sẵn theo khóa ghép và giữ trong bộ nhớ executor; mỗi lô chỉ chia lại phần dữ liệu mới.
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")


def read(topic):
    return L.parse_kafka(
        spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka.busdelay.svc:9092")
        .option("subscribe", topic).option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 20000)          # lần đầu có nhiều dữ liệu tồn: chia nhỏ lô
        .option("failOnDataLoss", "false")              # Kafka đã xóa dữ liệu quá 3 ngày: bỏ qua, không dừng
        .load())


def call(sql):
    """Chạy một câu SQL trả về một giá trị (chuỗi)."""
    conn = spark._jvm.java.sql.DriverManager.getConnection(JDBC, USER, PASSWORD)
    try:
        rs = conn.createStatement().executeQuery(sql)
        return rs.getString(1) if rs.next() else None
    finally:
        conn.close()


fetched = {}  # lô của luồng positions -> lúc bộ thu tải bản tin mới nhất trong lô (epoch giây)


def note_fetched(batch_id):
    fetched[batch_id] = float(call("SELECT extract(epoch FROM max(fetched_at)) FROM stg_vehicle_position") or 0)


def watch(queries):
    """Vòng lặp chính: công bố mốc "dữ liệu đã đủ" (advance_ready trong TimescaleDB), cũng là nơi đánh giá cảnh báo.
    Mỗi luồng cần thiết báo lô gần nhất có đọc hết Kafka tại lúc bắt đầu lô không. Mốc = lần tải mới nhất của positions mà lô
    chứa nó bắt đầu TRƯỚC lần đọc hết gần nhất của MỌI luồng, trừ SETTLE (vị trí xe tới chậm hơn lúc tải).
    Đang đuổi kịp (còn bản tin tồn) thì mốc đứng yên; kịp rồi advance_ready đánh giá bù cả đoạn theo từng phút."""
    caught, seen, loads, ready = {}, {}, [], 0.0
    while not spark.streams.awaitAnyTermination(3):   # luồng nào hỏng thì lỗi được ném ra ở đây, pod khởi động lại
        for q in queries:
            p = q.lastProgress
            if p is None or p["batchId"] == seen.get(q.name) and p["numInputRows"] == 0:
                continue
            seen[q.name] = p["batchId"]
            start_at = datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00")).timestamp()
            # thiếu số đo = lô dở dang của lần chạy trước được chạy lại: chưa biết còn tồn bao nhiêu, coi như chưa kịp
            behind = [(src["metrics"] or {}).get("maxOffsetsBehindLatest") for src in p["sources"]]
            if all(b is not None and float(b) == 0 for b in behind):
                caught[q.name] = start_at
            if q.name == "positions" and p["batchId"] in fetched:
                loads.append((start_at, fetched.pop(p["batchId"])))
        if len(caught) < len(queries):
            continue
        limit = min(caught.values())
        new = max((f for at, f in loads if at <= limit), default=0) - SETTLE
        loads = [x for x in loads if x[0] > limit]
        if new > ready:
            try:
                t0 = time.time()
                call(f"SELECT advance_ready(to_timestamp({new}))")
                if time.time() - t0 > 5 or ready == 0:
                    print(f"Dữ liệu đã đủ tới {datetime.fromtimestamp(new, timezone.utc):%H:%M:%S} UTC "
                          f"(chậm {time.time() - new:.0f} giây), đánh giá bù mất {time.time() - t0:.1f} giây")
                ready = new
            except Exception as e:  # noqa: BLE001  lỗi đánh giá không được làm dừng việc ghi dữ liệu; lần sau bù tiếp
                print(f"advance_ready lỗi: {e}")


def upsert(table, cols, key, update=False, after=None, sql=None):
    """Hàm foreachBatch: ghi lô vào bảng tạm stg_<table>, rồi INSERT ... ON CONFLICT sang bảng chính (hoặc câu `sql`
    tự viết); xong gọi after(số lô)."""
    c = ", ".join(cols)
    on_conflict = ("DO UPDATE SET " + ", ".join(f"{x} = EXCLUDED.{x}" for x in cols if x not in key)
                   if update else "DO NOTHING")
    sql = sql or f"INSERT INTO {table} ({c}) SELECT {c} FROM stg_{table} ON CONFLICT ({', '.join(key)}) {on_conflict}"

    def write(batch, batch_id):
        batch = batch.select(*cols)
        if batch.isEmpty():
            return
        (batch.write.mode("overwrite").option("truncate", "true")
         .jdbc(JDBC, f"stg_{table}", properties={"user": USER, "password": PASSWORD, "driver": "org.postgresql.Driver"}))
        conn = spark._jvm.java.sql.DriverManager.getConnection(JDBC, USER, PASSWORD)
        try:
            conn.createStatement().execute(sql)
        finally:
            conn.close()
        if after:
            after(batch_id)
    return write


gtfs = L.latest_gtfs(spark)
dates = L.service_dates()
stop_times = (L.active_stop_times(spark, gtfs, dates)
              .repartition(PARTITIONS, "trip_id", "stop_sequence")
              .sortWithinPartitions("trip_id", "stop_sequence").cache())
print(f"Lịch chạy: {gtfs}, ngày {dates}, {stop_times.count()} dòng giờ dừng của xe buýt")
# Trạm cuối mỗi chuyến: cảnh báo đứng yên/mất tín hiệu bỏ qua xe đã về bến cuối (refresh_alerts)
(stop_times.groupBy("trip_id").agg(F.max(F.col("stop_sequence").cast("int")).alias("last_stop_sequence"),
                                   F.max_by("sched_stop_id", F.col("stop_sequence").cast("int")).alias("stop_id"),
                                   F.max_by("arrival_sec", F.col("stop_sequence").cast("int")).cast("int").alias("arrival_sec"))
 .write.mode("overwrite").option("truncate", "true")
 .jdbc(JDBC, "trip_last_stop", properties={"user": USER, "password": PASSWORD, "driver": "org.postgresql.Driver"}))
call("SELECT remember_terminals()")
# Tên trạm: hiển thị trạm vừa qua / trạm kế tiếp trong khung thông tin trên bản đồ
(spark.read.parquet(f"{gtfs}/stops").select("stop_id", "stop_name")
 .write.mode("overwrite").option("truncate", "true")
 .jdbc(JDBC, "gtfs_stop", properties={"user": USER, "password": PASSWORD, "driver": "org.postgresql.Driver"}))

pos = (L.positions(read("vehicle_positions")).withWatermark("ts", WATERMARK)
       .dropDuplicatesWithinWatermark(["vehicle_id", "ts"]))
running = L.positions(read("vehicle_positions")).withWatermark("ts", WATERMARK)  # phía phải của phép nối
delays = (L.current_trips(L.trip_delays(read("trip_updates"), stop_times).withWatermark("ts", WATERMARK), running)
          .dropDuplicatesWithinWatermark(["trip_id", "ts"]))



def start(df, name, table, cols, key, update=False, mode="append", after=None, sql=None):
    return (df.writeStream.queryName(name).outputMode(mode).trigger(processingTime=TRIGGER)
            .option("checkpointLocation", f"{CHECKPOINT}/{name}")
            .foreachBatch(upsert(table, cols, key, update, after, sql)).start())


positions = start(pos, "positions", "vehicle_position", L.POS_COLS, ["vehicle_id", "ts"], after=note_fetched)
passages = start(L.stop_passages(L.positions(read("vehicle_positions")), stop_times), "passages", "stop_passage", L.PASS_COLS,
                 [], sql=L.PASS_SQL)
predictions = start(delays, "delays", "delay_event", L.DELAY_COLS, ["trip_id", "ts"])
start(L.route_minute(delays), "route_minute", "route_delay_1m", L.ROUTE_COLS, ["route_id", "bucket"], update=True)
watch([positions, passages, predictions])
