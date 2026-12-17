"""Đối chiếu số bản tin qua từng tầng, theo giờ thu (UTC): file gốc -> Kafka -> Parquet trên MinIO -> TimescaleDB.
Khóa so sánh: (mã xe hoặc mã chuyến, thời điểm của bản tin). Chỉ đọc. Job Spark chạy trong pod:
  MOUNT_BUSDATA=1 SPARK_MASTER='local[3]' SPARK_DRIVER_MEMORY=2g DRIVER_POD_LIMIT=3Gi APPS_CM=spark-apps-test \
    sh spark/submit.sh reconcile.py <từ, vd 2026-12-17T10> <đến, không gồm>
"""
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

import delay_logic as L

t1, t2 = (datetime.fromisoformat(x if ":" in x else x + ":00").replace(tzinfo=timezone.utc) for x in sys.argv[1:3])
a, b = int(t1.timestamp() * 1000), int(t2.timestamp() * 1000)
spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")   # log WARN quá dài bị Kubernetes cắt mất kết quả
out = []
spark.conf.set("spark.sql.shuffle.partitions", "8")
days = sorted({t1.strftime("%Y-%m-%d"), t2.strftime("%Y-%m-%d")})
hour = F.date_format(F.timestamp_millis("fetched_at"), "dd/MM HH").alias("gio")
KEY = {"vehicle_positions": ("vehicle", "$.vehicle.vehicle.id"), "trip_updates": ("trip_update", "$.trip_update.trip.trip_id")}


def keep(df, key):
    return (df.where((F.col("fetched_at") >= a) & (F.col("fetched_at") < b))
            .select(hour, key.alias("k"), F.coalesce("event_ts", "fetched_at").alias("ts")))


def stat(df, name):
    return df.groupBy("gio").agg(F.count("*").alias(name), F.countDistinct("k", "ts").alias(name + "_khac_nhau"))


for topic, (body, path) in KEY.items():
    files = [f"file:///busdata/raw/{topic}/{d}" for d in days if os.path.isdir(f"/busdata/raw/{topic}/{d}")]
    raw = keep(L.parse_raw(spark.read.text(files), body), F.get_json_object("entity", path))
    kaf = keep(L.parse_kafka(spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka.busdelay.svc:9092")
                             .option("subscribe", topic).option("failOnDataLoss", "false").load()), F.col("entity_key"))
    lake = keep(spark.read.parquet(f"s3a://raw/topics/{topic}").where(F.col("date").isin(days)), F.col("entity_key"))
    res = stat(raw, "file").join(stat(kaf, "kafka"), "gio", "left").join(stat(lake, "minio"), "gio", "left")
    miss = lambda df, n: raw.join(df.select("k", "ts").distinct(), ["k", "ts"], "left_anti").groupBy("gio").agg(F.count("*").alias(n))  # noqa: E731
    res = res.join(miss(kaf, "thieu_kafka"), "gio", "left").join(miss(lake, "thieu_minio"), "gio", "left")
    if topic == "vehicle_positions":
        db = (spark.read.jdbc("jdbc:postgresql://timescaledb.busdelay.svc:5432/busdelay",
                              f"(SELECT vehicle_id k, ts t FROM vehicle_position WHERE ts > '{t1.isoformat()}'::timestamptz - interval '1 hour' "
                              f"AND ts < '{t2.isoformat()}'::timestamptz + interval '10 minutes') x",
                              properties={"user": "busdelay", "password": os.environ["PGPASSWORD"], "driver": "org.postgresql.Driver"})
              .select("k", (F.unix_micros("t") / 1000).cast("long").alias("ts")))
        res = res.join(miss(db, "thieu_db"), "gio", "left")
    out += [(topic, r.asDict()) for r in res.fillna(0).orderBy("gio").collect()]
for x in out:
    print("DOI_CHIEU", *x)
spark.stop()
