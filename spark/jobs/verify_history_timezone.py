"""Kiểm chứng múi giờ của dữ liệu lịch sử MBTA (giờ dạng 1900-01-01THH:MM:SSZ): so giờ theo lịch tại các trạm mốc
với lịch chạy GTFS (giờ Boston theo định nghĩa). Dịch giờ lịch sử đi k phút (k = -300..300, bước 60) rồi đếm số cặp
(tuyến, trạm, phút trong ngày) trùng với GTFS. Khớp nhiều nhất ở k = 0 -> giờ Boston; ở -300/-240 -> thực ra là UTC.
Hai ngày khác mùa lịch (dữ liệu lịch sử mới nhất là tháng 11, GTFS hiện tại từ 04/12) nên không khớp tuyệt đối.
Chạy: sh spark/submit.sh verify_history_timezone.py [ngày lịch sử, mặc định 2026-11-18] [ngày GTFS, mặc định 20261216]
"""
import sys
from datetime import datetime

from pyspark.sql import SparkSession, functions as F

import delay_logic as L

hist_day = sys.argv[1] if len(sys.argv) > 1 else "2026-11-18"
gtfs_day = sys.argv[2] if len(sys.argv) > 2 else "20261216"
assert datetime.strptime(hist_day, "%Y-%m-%d").weekday() == datetime.strptime(gtfs_day, "%Y%m%d").weekday(), "phải cùng thứ"

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  # bảng giờ dừng lớn: broadcast làm driver hết RAM
h =(spark.read.parquet("s3a://history/bus_arrival/").where(F.col("service_date") == hist_day)
     .select("route_id", "stop_id", (F.col("sched_sec") / 60).cast("int").alias("minute")).distinct())
gtfs = L.latest_gtfs(spark)
st = L.active_stop_times(spark, gtfs, [gtfs_day])
trips = spark.read.parquet(f"{gtfs}/trips").select("trip_id", "route_id")
g = (st.join(trips, "trip_id")
     .select("route_id", F.col("trip_id"), "stop_sequence", "arrival_sec", "departure_sec")
     .join(spark.read.parquet(f"{gtfs}/stop_times").select("trip_id", "stop_sequence", "stop_id"),
           ["trip_id", "stop_sequence"])
     .select("route_id", "stop_id", ((F.coalesce("departure_sec", "arrival_sec") / 60).cast("int") % 1440).alias("minute"))
     .distinct().cache())
print(f"lịch sử {hist_day}: {h.count()} cặp (tuyến, trạm, phút); GTFS {gtfs_day}: {g.count()} cặp")
# Mọi độ dịch trong một truy vấn (không chạy 11 job riêng)
shifts = spark.range(-5, 6).select((F.col("id") * 60).cast("int").alias("k"))
res = (h.crossJoin(shifts).select("route_id", "stop_id", "k", ((F.col("minute") + F.col("k")) % 1440).alias("minute"))
       .join(g, ["route_id", "stop_id", "minute"]).groupBy("k").count().orderBy("k").collect())
for r in res:
    print(f"dịch {r.k // 60:+d} giờ: {r['count']} cặp trùng")
spark.stop()
