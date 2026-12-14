"""Phân tích lịch sử (job Spark batch; Airflow chạy hằng tuần): điểm nghẽn, dồn xe, tương quan thời tiết.
Đọc: s3a://history/bus_arrival/ (lịch sử MBTA), s3a://weather/hourly/ (Open-Meteo, giờ Boston).
Ghi đè các bảng report_* trong TimescaleDB (Grafana đọc).

Quy ước (ghi chú triển khai mục 9 và 10):
- Chỉ các điểm đo theo lịch (standard_type = Schedule) mới tính trễ; trễ = trên 5 phút.
- Dồn xe: điểm đo theo giãn cách (standard_type = Headway): giãn cách thực tế < 25% giãn cách theo lịch.
- Thời tiết theo giờ: tuyết nếu snowfall > 0; mưa nếu precipitation >= 0,5 mm; còn lại khô ráo.
  Đây là mối liên quan, không chứng minh nguyên nhân.
- Tác nhân thời tiết (quyết định 14/12, mỗi giờ có thể thuộc nhiều tác nhân): mưa >= 0,5 mm/giờ, tuyết > 0 cm/giờ,
  nóng >= 30°C, lạnh <= -10°C, gió mạnh >= 40 km/h; không thuộc tác nhân nào = bình thường.
Các ngưỡng do nhóm tự đặt, đổi ở đầu file.
"""
import os

from pyspark.sql import SparkSession, functions as F

from delay_logic import latest_gtfs

LATE_SEC = 300
BUNCH_RATIO = 0.25
RAIN_MM = 0.5
HOT_C, COLD_C, WIND_KMH = 30, -10, 40
JDBC = "jdbc:postgresql://timescaledb.busdelay.svc:5432/busdelay"
PROPS = {"user": "busdelay", "password": os.environ["PGPASSWORD"], "driver": "org.postgresql.Driver"}

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "8")


def save(df, table):
    df.write.mode("overwrite").option("truncate", "true").jdbc(JDBC, table, properties=PROPS)
    print(f"{table}: {df.count()} dòng")


def late_stats(df):
    return [F.count("*").alias("n"),
            F.round(100 * F.avg((F.col("delay_sec") > LATE_SEC).cast("int")), 2).alias("late_rate_pct"),
            F.round(F.percentile_approx("delay_sec", 0.5) / 60, 2).alias("median_delay_min"),
            F.round(F.percentile_approx("delay_sec", 0.9) / 60, 2).alias("p90_delay_min")]


h = spark.read.parquet("s3a://history/bus_arrival/")
# Mã tuyến lịch sử khác dữ liệu thời gian thực: "01" thay vì "1", "SL1" thay vì mã GTFS "741".
# Bỏ số 0 đầu rồi đổi tên ngắn (route_short_name) sang route_id của GTFS, để ghép được với dữ liệu realtime.
names = (spark.read.parquet(f"{latest_gtfs(spark)}/routes").where("route_type = '3'")
         .select(F.col("route_short_name").alias("short"), F.col("route_id").alias("gtfs_route_id")))
h = (h.withColumn("short", F.regexp_replace("route_id", r"^0+(?=\d)", ""))
     .join(F.broadcast(names), "short", "left")
     .withColumn("route_id", F.coalesce("gtfs_route_id", "short")).drop("short", "gtfs_route_id"))
h = h.withColumn("year", F.year("service_date")).withColumn("hour", (F.col("sched_sec") / 3600).cast("int") % 24) \
     .withColumn("day_type", F.when(F.dayofweek("service_date").isin(1, 7), "cuối tuần").otherwise("ngày thường"))
sched = h.where((F.col("standard_type") == "Schedule") & F.col("delay_sec").isNotNull()).cache()
headway = h.where((F.col("standard_type") == "Headway") & (F.col("scheduled_headway") > 0)
                  & F.col("headway").isNotNull())
print(f"lịch sử: {sched.count()} điểm đo theo lịch, từ {sched.agg(F.min('service_date')).first()[0]} "
      f"đến {sched.agg(F.max('service_date')).first()[0]}")

# 1. Điểm nghẽn theo tuyến, theo trạm (mốc thời gian), theo giờ trong ngày
save(sched.groupBy("route_id").agg(*late_stats(sched)).where("n >= 1000"), "report_route")
save(sched.groupBy("route_id", "stop_id", "time_point_id").agg(*late_stats(sched)).where("n >= 500")
     .orderBy(F.desc("late_rate_pct")).limit(300), "report_stop")
save(sched.groupBy("day_type", "hour").agg(*late_stats(sched)), "report_hour")
save(sched.groupBy(F.date_trunc("month", "service_date").cast("date").alias("month")).agg(*late_stats(sched)),
     "report_month")
# Mức trễ thường lệ theo tuyến, loại ngày, giờ: mốc so sánh cho cảnh báo "tuyến trễ bất thường" (refresh_alerts)
save(sched.groupBy("route_id", "day_type", "hour").agg(F.count("*").alias("n"), F.avg("delay_sec").alias("avg_delay_sec"))
     .where("n >= 50"), "report_route_hour")
# Như trên nhưng tách theo năm, không lọc n: bảng so sánh của dashboard (năm ngoái, mọi năm) tự cộng có trọng số n
save(sched.groupBy("year", "route_id", "day_type", "hour")
     .agg(F.count("*").alias("n"), F.avg("delay_sec").alias("avg_delay_sec")), "report_route_hour_year")

# 2. Dồn xe
save(headway.groupBy("route_id").agg(
    F.count("*").alias("n"),
    F.round(100 * F.avg((F.col("headway") < BUNCH_RATIO * F.col("scheduled_headway")).cast("int")), 2)
    .alias("bunching_rate_pct"),
    F.round(F.percentile_approx(F.col("headway") / F.col("scheduled_headway"), 0.5), 2).alias("median_headway_ratio"),
).where("n >= 1000"), "report_bunching")

# 3. Thời tiết (giờ Boston), ghép theo ngày + giờ theo lịch
w = spark.read.json("s3a://weather/hourly/").select(
    F.to_date(F.substring("time", 1, 10)).alias("service_date"), F.substring("time", 12, 2).cast("int").alias("hour"),
    "precipitation", "snowfall", "temperature_2m", "wind_speed_10m")
w = w.withColumn("weather", F.when(F.col("snowfall") > 0, "tuyết").when(F.col("precipitation") >= RAIN_MM, "mưa")
                 .otherwise("khô ráo"))
sw = sched.join(w, ["service_date", "hour"])
save(sw.groupBy("weather").agg(*late_stats(sw), F.countDistinct("service_date", "hour").alias("hours")), "report_weather")
save(sw.groupBy("weather", "day_type", "hour").agg(*late_stats(sw)).where("n >= 200"), "report_weather_hour")

# 4. Theo năm/tháng và tác nhân thời tiết: nhóm biểu đồ "Phân tích từng năm" và "Phân tích xu hướng"
factors = F.array_compact(F.array(
    F.when(F.col("precipitation") >= RAIN_MM, F.lit("Mưa")), F.when(F.col("snowfall") > 0, F.lit("Tuyết")),
    F.when(F.col("temperature_2m") >= HOT_C, F.lit("Nóng")), F.when(F.col("temperature_2m") <= COLD_C, F.lit("Lạnh")),
    F.when(F.col("wind_speed_10m") >= WIND_KMH, F.lit("Gió mạnh"))))
wf = sw.withColumn("factor", F.explode(F.when(F.size(factors) > 0, factors).otherwise(F.array(F.lit("Bình thường")))))
save(wf.groupBy("year", F.month("service_date").alias("month"), "factor")
     .agg(*late_stats(wf), F.round(F.avg("delay_sec") / 60, 2).alias("avg_delay_min"),
          F.countDistinct("service_date", "hour").alias("hours")), "report_weather_month")
spark.stop()
