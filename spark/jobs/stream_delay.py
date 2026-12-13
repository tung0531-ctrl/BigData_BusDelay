"""Spark Structured Streaming: Kafka -> độ trễ xe buýt -> TimescaleDB. Chạy suốt phiên realtime (Deployment spark-streaming).

Ba luồng ghi, mỗi lô ~20 giây:
- vehicle_position: vị trí xe (bỏ trùng theo vehicle_id + ts).
- delay_event: độ trễ dự đoán tại trạm kế tiếp của các chuyến ĐANG CHẠY (bỏ trùng theo trip_id + ts).
- route_delay_1m: mỗi phút, độ trễ mới nhất của từng chuyến đang chạy rồi gộp theo tuyến (có watermark).
Chuyến đang chạy = có vị trí xe trên đúng chuyến đó quanh thời điểm bản tin (nối bán phần giữa hai luồng,
xem delay_logic.current_trips); TripUpdates có cả các chuyến sắp chạy, nay bị loại.
Ghi bằng upsert qua bảng tạm stg_*, nên chạy lại một lô không sinh dòng trùng.
Tiến độ (offset Kafka, trạng thái cửa sổ) lưu ở s3a://checkpoints/stream_delay/, khởi động lại thì chạy tiếp.
Lịch chạy: phiên bản GTFS mới nhất trong MinIO, các chuyến xe buýt của hôm qua/hôm nay/ngày mai (giờ Boston).
"""
import os

from pyspark.sql import SparkSession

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


def upsert(table, cols, key, update=False):
    """Hàm foreachBatch: ghi lô vào bảng tạm stg_<table>, rồi INSERT ... ON CONFLICT sang bảng chính."""
    c = ", ".join(cols)
    on_conflict = ("DO UPDATE SET " + ", ".join(f"{x} = EXCLUDED.{x}" for x in cols if x not in key)
                   if update else "DO NOTHING")
    sql = f"INSERT INTO {table} ({c}) SELECT {c} FROM stg_{table} ON CONFLICT ({', '.join(key)}) {on_conflict}"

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
    return write


gtfs = L.latest_gtfs(spark)
dates = L.service_dates()
stop_times = (L.active_stop_times(spark, gtfs, dates)
              .repartition(PARTITIONS, "trip_id", "stop_sequence")
              .sortWithinPartitions("trip_id", "stop_sequence").cache())
print(f"Lịch chạy: {gtfs}, ngày {dates}, {stop_times.count()} dòng giờ dừng của xe buýt")

pos = (L.positions(read("vehicle_positions")).withWatermark("ts", WATERMARK)
       .dropDuplicatesWithinWatermark(["vehicle_id", "ts"]))
running = L.positions(read("vehicle_positions")).withWatermark("ts", WATERMARK)  # phía phải của phép nối
delays = (L.current_trips(L.trip_delays(read("trip_updates"), stop_times).withWatermark("ts", WATERMARK), running)
          .dropDuplicatesWithinWatermark(["trip_id", "ts"]))

POS_COLS = ["ts", "vehicle_id", "trip_id", "route_id", "direction_id", "lat", "lon", "bearing", "current_status",
            "stop_id", "current_stop_sequence", "occupancy_status", "fetched_at"]
DELAY_COLS = ["ts", "trip_id", "route_id", "direction_id", "vehicle_id", "stop_id", "stop_sequence", "scheduled_ts",
              "predicted_ts", "delay_sec", "delay_level", "fetched_at"]
ROUTE_COLS = ["bucket", "route_id", "trips", "avg_delay_sec", "max_delay_sec", "late_trips", "severe_trips"]


def start(df, name, table, cols, key, update=False, mode="append"):
    return (df.writeStream.queryName(name).outputMode(mode).trigger(processingTime=TRIGGER)
            .option("checkpointLocation", f"{CHECKPOINT}/{name}")
            .foreachBatch(upsert(table, cols, key, update)).start())


start(pos, "positions", "vehicle_position", POS_COLS, ["vehicle_id", "ts"])
start(delays, "delays", "delay_event", DELAY_COLS, ["trip_id", "ts"])
start(L.route_minute(delays), "route_minute", "route_delay_1m", ROUTE_COLS, ["route_id", "bucket"], update=True)
spark.streams.awaitAnyTermination()
