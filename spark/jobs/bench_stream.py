"""Đo thông lượng xử lý streaming: chạy đúng logic của stream_delay.py (ghép lịch, lọc chuyến đang chạy, cửa sổ 1 phút)
trên TOÀN BỘ dữ liệu đang có trong Kafka, ghi ra sink "noop" (không ghi đâu) để chỉ đo phần xử lý.
Dùng: SPARK_EXECUTORS=<n> sh spark/submit.sh bench_stream.py <tên lần chạy>   (xem spark/bench.sh)
In: số bản tin vào, thời gian, bản tin/giây. Checkpoint tạm ở s3a://checkpoints/bench/<tên>, xóa sau khi đo.
"""
import sys
import time

from pyspark.sql import SparkSession

import delay_logic as L

run = sys.argv[1]
spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "6")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", "100000")
KAFKA = {"kafka.bootstrap.servers": "kafka.busdelay.svc:9092", "startingOffsets": "earliest", "failOnDataLoss": "false"}

total = sum(spark.read.format("kafka").options(**KAFKA, subscribe=t).load().count()
            for t in ("trip_updates", "vehicle_positions"))
stop_times = (L.active_stop_times(spark, L.latest_gtfs(spark), L.service_dates())
              .repartition(6, "trip_id", "stop_sequence").sortWithinPartitions("trip_id", "stop_sequence").cache())
stop_times.count()


def read(topic):
    return L.parse_kafka(spark.readStream.format("kafka").options(**KAFKA, subscribe=topic)
                         .option("maxOffsetsPerTrigger", 50000).load())


running = L.positions(read("vehicle_positions")).withWatermark("ts", "2 minutes")
delays = (L.current_trips(L.trip_delays(read("trip_updates"), stop_times).withWatermark("ts", "2 minutes"), running)
          .dropDuplicatesWithinWatermark(["trip_id", "ts"]))
q = (L.route_minute(delays).writeStream.format("noop").outputMode("append")
     .option("checkpointLocation", f"s3a://checkpoints/bench/{run}").trigger(availableNow=True).start())
t0 = time.time()
q.awaitTermination()
dt = time.time() - t0
rows = sum(p["numInputRows"] for p in q.recentProgress)
execs = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
print(f"BENCH {run}: executor={execs} bản_tin_kafka={total} đã_xử_lý={rows} lô={len(q.recentProgress)} "
      f"thời_gian={dt:.0f}s thông_lượng={rows / dt:.0f} bản_tin/giây")
spark.stop()
