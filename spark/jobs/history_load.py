"""Nạp dữ liệu lịch sử giờ đến/đi của xe buýt MBTA (một năm) vào MinIO. Job Spark batch; Airflow chạy hằng tháng.
Dùng: history_load.py <năm>   (đang có: 2025, 2026 — quyết định 13/12)

- Bỏ qua nếu file trên ArcGIS chưa đổi so với lần nạp trước (so trường 'modified' của item).
- Giữ ZIP gốc: s3a://history/zip/year=<năm>.zip ; CSV giải nén chỉ nằm tạm trong s3a://history/_staging/ rồi xóa.
- Parquet: s3a://history/bus_arrival/year=<năm>/month=<tháng>/
  Thêm cột: sched_sec, actual_sec (giây trong ngày), delay_sec = thực tế - lịch (giây).
  Giờ trong file có dạng 1900-01-01THH:MM:SSZ, tức chỉ có giờ trong ngày. Giả định đó là giờ địa phương Boston
  (chữ Z không đúng nghĩa UTC) — cần kiểm chứng; phân tích theo giờ trong ngày phụ thuộc giả định này.
"""
import json
import os
import shutil
import sys
import tempfile
import urllib.request
import zipfile

from pyspark.sql import SparkSession, functions as F

ITEMS = {2025: "924df13d845f4907bb6a6c3ed380d57a", 2026: "9d8a8cad277545c984c1b25ed10b7d3c"}
API = "https://www.arcgis.com/sharing/rest/content/items/"
UA = {"User-Agent": "bus-delay-history/1.0"}


def tod_sec(col):
    """'1900-01-01T19:08:00Z' -> 68880 (giây trong ngày)."""
    t = F.substring(col, 12, 8)
    return (F.substring(t, 1, 2).cast("int") * 3600 + F.substring(t, 4, 2).cast("int") * 60
            + F.substring(t, 7, 2).cast("int"))


def transform(df):
    df = df.toDF(*[c.strip().lstrip("\ufeff") for c in df.columns])
    sched, actual = tod_sec(F.col("scheduled")), tod_sec(F.col("actual"))
    raw = actual - sched
    # chuyến qua nửa đêm: lệch hơn nửa ngày thì cộng/trừ một ngày
    delay = F.when(raw > 43200, raw - 86400).when(raw < -43200, raw + 86400).otherwise(raw)
    return df.select(
        F.to_date("service_date").alias("service_date"), "route_id", "direction_id", "half_trip_id", "stop_id",
        "time_point_id", F.col("time_point_order").cast("int").alias("time_point_order"), "point_type",
        "standard_type", sched.alias("sched_sec"), actual.alias("actual_sec"), delay.cast("int").alias("delay_sec"),
        F.col("scheduled_headway").cast("int").alias("scheduled_headway"), F.col("headway").cast("int").alias("headway"),
    ).withColumn("month", F.month("service_date"))


def main(year):
    spark = SparkSession.builder.getOrCreate()
    jvm = spark._jvm
    P = jvm.org.apache.hadoop.fs.Path
    fs = P("s3a://history/").getFileSystem(spark._jsc.hadoopConfiguration())
    meta = json.load(urllib.request.urlopen(urllib.request.Request(f"{API}{ITEMS[year]}?f=json", headers=UA), timeout=60))
    marker = f"s3a://history/_loaded/year={year}.json"
    if fs.exists(P(marker)):
        s = fs.open(P(marker))
        old = json.loads(jvm.org.apache.commons.io.IOUtils.toString(s, "UTF-8"))
        s.close()
        if old.get("modified") == meta["modified"]:
            print(f"Năm {year}: file trên ArcGIS chưa đổi, bỏ qua.")
            return

    tmp = tempfile.mkdtemp()
    zpath = os.path.join(tmp, f"{year}.zip")
    with urllib.request.urlopen(urllib.request.Request(f"{API}{ITEMS[year]}/data", headers=UA), timeout=900) as r, \
            open(zpath, "wb") as f:
        shutil.copyfileobj(r, f, 1 << 20)
    print(f"Năm {year}: đã tải {os.path.getsize(zpath) >> 20} MB")
    fs.copyFromLocalFile(False, True, P("file://" + zpath), P(f"s3a://history/zip/year={year}.zip"))

    staging = f"s3a://history/_staging/{year}"
    with zipfile.ZipFile(zpath) as z:
        for name in [n for n in z.namelist() if n.lower().endswith(".csv")]:
            local = z.extract(name, tmp)  # từng file một, đẩy lên rồi xóa ngay để đĩa tạm không đầy
            fs.copyFromLocalFile(True, True, P("file://" + local), P(f"{staging}/{os.path.basename(name)}"))
    os.remove(zpath)

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    df = transform(spark.read.option("header", True).csv(staging))
    df.write.mode("overwrite").partitionBy("month").parquet(f"s3a://history/bus_arrival/year={year}")
    out = spark.read.parquet(f"s3a://history/bus_arrival/year={year}")
    print(f"Năm {year}: {out.count()} dòng, {out.select('month').distinct().count()} tháng")
    fs.delete(P(staging), True)
    s = fs.create(P(marker), True)
    s.write(bytearray(json.dumps({"modified": meta["modified"]}).encode()))
    s.close()
    shutil.rmtree(tmp, ignore_errors=True)
    spark.stop()


if __name__ == "__main__":
    main(int(sys.argv[1]))
