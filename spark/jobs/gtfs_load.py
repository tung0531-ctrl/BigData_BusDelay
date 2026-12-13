"""Nạp lịch chạy GTFS Static của MBTA vào MinIO (job Spark batch; sau này Airflow chạy hằng ngày).

- Tải MBTA_GTFS.zip, đọc feed_info để lấy thời điểm phát hành của phiên bản.
- Phiên bản đã có trong MinIO thì bỏ qua (chạy lại nhiều lần không sao).
- Giữ ZIP gốc: s3a://gtfs/zip/published=<ts>.zip
- Các bảng cần dùng thành Parquet: s3a://gtfs/published=<ts>/<bảng>/
  stop_times có thêm arrival_sec, departure_sec (số giây kể từ nửa đêm ngày khai thác, có thể > 86400).
"""
import os
import re
import shutil
import tempfile
import urllib.request
import zipfile

from pyspark.sql import SparkSession, functions as F

URL = "https://cdn.mbta.com/MBTA_GTFS.zip"
TABLES = ["feed_info", "routes", "trips", "stops", "stop_times", "calendar", "calendar_dates", "shapes"]


def published_tag(feed_version):
    """'Winter 2027, 2026-12-10T21:41:25+00:00, version D' -> '20261210T214125Z' (dùng làm tên thư mục)."""
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})", feed_version)
    if not m:
        raise ValueError("không đọc được thời điểm phát hành: " + feed_version)
    return "{}{}{}T{}{}{}Z".format(*m.groups())


def hms_to_sec(col):
    """'25:10:00' -> 90600; rỗng -> null."""
    p = F.split(col, ":")
    return (p[0].cast("int") * 3600 + p[1].cast("int") * 60 + p[2].cast("int")).cast("int")


def main():
    spark = SparkSession.builder.getOrCreate()
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs_of = lambda p: jvm.org.apache.hadoop.fs.Path(p).getFileSystem(conf)  # noqa: E731

    # Mọi thứ đi qua đĩa tạm, không giữ cả file trong RAM (stop_times giải nén ~230 MB: từng làm driver hết RAM)
    tmp = tempfile.mkdtemp()
    zpath = os.path.join(tmp, "gtfs.zip")
    req = urllib.request.Request(URL, headers={"User-Agent": "bus-delay-gtfs/1.0"})
    with urllib.request.urlopen(req, timeout=900) as r, open(zpath, "wb") as f:
        shutil.copyfileobj(r, f, 1 << 20)
    with zipfile.ZipFile(zpath) as z:
        feed_version = z.read("feed_info.txt").decode("utf-8-sig").splitlines()[1]
        tag = published_tag(feed_version)
        out = f"s3a://gtfs/published={tag}"
        fs = fs_of(out)
        if fs.exists(jvm.org.apache.hadoop.fs.Path(out + "/_SUCCESS_ALL")):
            print(f"Phiên bản {tag} đã có, bỏ qua.")
            return
        z.extractall(tmp, [t + ".txt" for t in TABLES])

    # Chép ZIP gốc và các file .txt lên MinIO (executor đọc từ đó, không đọc được ổ của driver); Hadoop đọc dần từ đĩa
    def put(local, path):
        fs.copyFromLocalFile(True, True, jvm.org.apache.hadoop.fs.Path("file://" + local),
                             jvm.org.apache.hadoop.fs.Path(path))

    put(zpath, f"s3a://gtfs/zip/published={tag}.zip")
    staging = f"s3a://gtfs/_staging/{tag}"
    for t in TABLES:
        put(os.path.join(tmp, t + ".txt"), f"{staging}/{t}.txt")

    for t in TABLES:
        df = spark.read.option("header", True).option("encoding", "UTF-8").csv(f"{staging}/{t}.txt")
        df = df.toDF(*[c.lstrip("\ufeff") for c in df.columns])
        if t == "stop_times":
            df = (df.withColumn("stop_sequence", F.col("stop_sequence").cast("int"))
                  .withColumn("arrival_sec", hms_to_sec(F.col("arrival_time")))
                  .withColumn("departure_sec", hms_to_sec(F.col("departure_time"))))
        df.write.mode("overwrite").parquet(f"{out}/{t}")
        print(f"{t}: {df.count()} dòng")

    fs.delete(jvm.org.apache.hadoop.fs.Path(staging), True)
    marker = fs.create(jvm.org.apache.hadoop.fs.Path(out + "/_SUCCESS_ALL"), True)  # đánh dấu đã nạp đủ mọi bảng
    marker.write(bytearray(feed_version.encode()))
    marker.close()
    shutil.rmtree(tmp, ignore_errors=True)
    print(f"Đã nạp phiên bản {tag}: {feed_version}")
    spark.stop()


if __name__ == "__main__":
    main()
