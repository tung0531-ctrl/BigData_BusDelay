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
Sau mỗi lô vị trí xe, gọi hàm SQL refresh_alerts() để mở/đóng cảnh báo (bảng alert; định nghĩa trong busdelay_schema.sql).
Tiến độ (offset Kafka, trạng thái cửa sổ) lưu ở s3a://checkpoints/stream_delay/, khởi động lại thì chạy tiếp.
Lịch chạy: phiên bản GTFS mới nhất trong MinIO, các chuyến xe buýt của hôm qua/hôm nay/ngày mai (giờ Boston).
"""
import os

from pyspark.sql import SparkSession, functions as F

import delay_logic as L

JDBC = "jdbc:postgresql://timescaledb.busdelay.svc:5432/busdelay"
USER, PASSWORD = "busdelay", os.environ["PGPASSWORD"]
CHECKPOINT = "s3a://checkpoints/stream_delay"
WATERMARK = "2 minutes"
TRIGGER = "20 seconds"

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


def refresh_alerts():
    """Đánh giá lại cảnh báo (hàm SQL refresh_alerts trong TimescaleDB). Lỗi thì chỉ ghi log, không làm dừng việc ghi dữ liệu."""
    conn = spark._jvm.java.sql.DriverManager.getConnection(JDBC, USER, PASSWORD)
    try:
        conn.createStatement().execute("SELECT refresh_alerts()")
    except Exception as e:  # noqa: BLE001
        print(f"refresh_alerts lỗi: {e}")
    finally:
        conn.close()


def upsert(table, cols, key, update=False, after=None, sql=None):
    """Hàm foreachBatch: ghi lô vào bảng tạm stg_<table>, rồi INSERT ... ON CONFLICT sang bảng chính (hoặc câu `sql`
    tự viết); xong gọi after()."""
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
            after()
    return write


gtfs = L.latest_gtfs(spark)
dates = L.service_dates()
stop_times = (L.active_stop_times(spark, gtfs, dates)
              .repartition(PARTITIONS, "trip_id", "stop_sequence")
              .sortWithinPartitions("trip_id", "stop_sequence").cache())
print(f"Lịch chạy: {gtfs}, ngày {dates}, {stop_times.count()} dòng giờ dừng của xe buýt")
# Trạm cuối mỗi chuyến: cảnh báo đứng yên/mất tín hiệu bỏ qua xe đã về bến cuối (refresh_alerts)
(stop_times.groupBy("trip_id").agg(F.max(F.col("stop_sequence").cast("int")).alias("last_stop_sequence"))
 .write.mode("overwrite").option("truncate", "true")
 .jdbc(JDBC, "trip_last_stop", properties={"user": USER, "password": PASSWORD, "driver": "org.postgresql.Driver"}))
# Tên trạm: hiển thị trạm vừa qua / trạm kế tiếp trong khung thông tin trên bản đồ
(spark.read.parquet(f"{gtfs}/stops").select("stop_id", "stop_name")
 .write.mode("overwrite").option("truncate", "true")
 .jdbc(JDBC, "gtfs_stop", properties={"user": USER, "password": PASSWORD, "driver": "org.postgresql.Driver"}))

pos = (L.positions(read("vehicle_positions")).withWatermark("ts", WATERMARK)
       .dropDuplicatesWithinWatermark(["vehicle_id", "ts"]))
running = L.positions(read("vehicle_positions")).withWatermark("ts", WATERMARK)  # phía phải của phép nối
delays = (L.current_trips(L.trip_delays(read("trip_updates"), stop_times).withWatermark("ts", WATERMARK), running)
          .dropDuplicatesWithinWatermark(["trip_id", "ts"]))

POS_COLS = ["ts", "vehicle_id", "trip_id", "route_id", "direction_id", "lat", "lon", "bearing", "current_status",
            "stop_id", "current_stop_sequence", "occupancy_status", "fetched_at"]
DELAY_COLS = ["ts", "trip_id", "route_id", "direction_id", "vehicle_id", "stop_id", "stop_sequence", "scheduled_ts",
              "predicted_ts", "delay_sec", "delay_level", "fetched_at"]
PASS_COLS = ["trip_id", "stop_sequence", "scheduled_ts", "stop_id", "route_id", "direction_id", "vehicle_id",
             "passed_ts", "delay_sec"]
PASS_KEY = "trip_id, stop_sequence, scheduled_ts"
# Trong một lô có thể có nhiều lần quan sát cùng một trạm: lấy lần sớm nhất; đã có trong bảng thì chỉ thay khi sớm hơn
PASS_SQL = (f"INSERT INTO stop_passage ({', '.join(PASS_COLS)}) SELECT DISTINCT ON ({PASS_KEY}) {', '.join(PASS_COLS)} "
            f"FROM stg_stop_passage ORDER BY {PASS_KEY}, passed_ts ON CONFLICT ({PASS_KEY}) DO UPDATE SET "
            "passed_ts = EXCLUDED.passed_ts, delay_sec = EXCLUDED.delay_sec, vehicle_id = EXCLUDED.vehicle_id "
            "WHERE EXCLUDED.passed_ts < stop_passage.passed_ts")
ROUTE_COLS = ["bucket", "route_id", "trips", "avg_delay_sec", "max_delay_sec", "late_trips", "severe_trips"]


def start(df, name, table, cols, key, update=False, mode="append", after=None, sql=None):
    return (df.writeStream.queryName(name).outputMode(mode).trigger(processingTime=TRIGGER)
            .option("checkpointLocation", f"{CHECKPOINT}/{name}")
            .foreachBatch(upsert(table, cols, key, update, after, sql)).start())


# Sau mỗi lô vị trí xe: đánh giá lại cảnh báo (mất tín hiệu cần chạy theo nhịp, kể cả khi xe không gửi gì mới)
start(pos, "positions", "vehicle_position", POS_COLS, ["vehicle_id", "ts"], after=refresh_alerts)
start(L.stop_passages(L.positions(read("vehicle_positions")), stop_times), "passages", "stop_passage", PASS_COLS, [],
      sql=PASS_SQL)
start(delays, "delays", "delay_event", DELAY_COLS, ["trip_id", "ts"])
start(L.route_minute(delays), "route_minute", "route_delay_1m", ROUTE_COLS, ["route_id", "bucket"], update=True)
spark.streams.awaitAnyTermination()
