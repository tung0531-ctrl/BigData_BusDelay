"""Nạp lịch chạy GTFS Static của MBTA vào MinIO (job Spark batch; sau này Airflow chạy hằng ngày).

- Tải MBTA_GTFS.zip, đọc feed_info để lấy thời điểm phát hành của phiên bản.
- Phiên bản đã có trong MinIO thì bỏ qua (chạy lại nhiều lần không sao).
- Giữ ZIP gốc: s3a://gtfs/zip/published=<ts>.zip
- `gtfs_load.py sync` (trước khi tính bù / bật stream): nạp thêm các ZIP bộ thu giữ ở D:\\bus_data\\gtfs (gắn vào /busdata),
  rồi chỉ tải của MBTA khi ETag đổi; mất mạng thì cảnh báo và dùng bản đã có.
- Các bảng cần dùng thành Parquet: s3a://gtfs/published=<ts>/<bảng>/
  stop_times có thêm arrival_sec, departure_sec (số giây kể từ nửa đêm ngày khai thác, có thể > 86400).
"""
import glob
import os
import re
import sys
import shutil
import tempfile
import urllib.error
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


def load_zip(spark, zpath):
    """Nạp một ZIP lịch vào MinIO (bỏ qua nếu phiên bản đã có). Trả về tag phiên bản."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs_of = lambda p: jvm.org.apache.hadoop.fs.Path(p).getFileSystem(conf)  # noqa: E731
    tmp = tempfile.mkdtemp()
    with zipfile.ZipFile(zpath) as z:
        feed_version = z.read("feed_info.txt").decode("utf-8-sig").splitlines()[1]
        tag = published_tag(feed_version)
        out = f"s3a://gtfs/published={tag}"
        fs = fs_of(out)
        if fs.exists(jvm.org.apache.hadoop.fs.Path(out + "/_SUCCESS_ALL")):
            print(f"Phiên bản {tag} đã có, bỏ qua.")
            shutil.rmtree(tmp, ignore_errors=True)
            return tag
        z.extractall(tmp, [t + ".txt" for t in TABLES])

    # Chép ZIP gốc và các file .txt lên MinIO (executor đọc từ đó, không đọc được ổ của driver); Hadoop đọc dần từ đĩa
    def put(local, path, delete=True):
        fs.copyFromLocalFile(delete, True, jvm.org.apache.hadoop.fs.Path("file://" + local),
                             jvm.org.apache.hadoop.fs.Path(path))

    put(zpath, f"s3a://gtfs/zip/published={tag}.zip", delete=zpath.startswith(tmp) or zpath.startswith("/tmp"))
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
    return tag


def download(etag=None):
    """Tải ZIP của MBTA vào đĩa tạm. etag: chỉ tải khi khác (304 -> None). Trả về (đường dẫn, etag mới)."""
    req = urllib.request.Request(URL, headers={"User-Agent": "bus-delay-gtfs/1.0"})
    if etag:
        req.add_header("If-None-Match", etag)
    zpath = os.path.join(tempfile.mkdtemp(), "gtfs.zip")
    try:
        with urllib.request.urlopen(req, timeout=900) as r, open(zpath, "wb") as f:
            shutil.copyfileobj(r, f, 1 << 20)
            return zpath, r.headers.get("ETag")
    except urllib.error.HTTPError as e:
        if e.code == 304:
            return None, etag
        raise


def sync(spark):
    """Trước khi tính bù / bật stream (quyết định 14/12): nạp mọi ZIP lịch bộ thu đã giữ trên ổ D mà MinIO chưa có,
    rồi hỏi MBTA có bản mới không (GET có điều kiện theo ETag lần trước). Mất mạng: cảnh báo, dùng bản đã có."""
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.Path("s3a://gtfs/").getFileSystem(spark._jsc.hadoopConfiguration())
    have = lambda tag: fs.exists(jvm.org.apache.hadoop.fs.Path(f"s3a://gtfs/published={tag}/_SUCCESS_ALL"))  # noqa: E731
    local = sorted(glob.glob("/busdata/gtfs/published=*.zip"))
    for z in local:
        tag = os.path.basename(z)[len("published="):-len(".zip")]
        if not have(tag):
            print(f"[tiến độ] Nạp lịch chạy {tag} (bộ thu đã giữ trên ổ D)")
            load_zip(spark, z)
    etag_path = jvm.org.apache.hadoop.fs.Path("s3a://gtfs/zip/latest.etag")
    old = None
    if fs.exists(etag_path):
        f = fs.open(etag_path)
        old = jvm.org.apache.commons.io.IOUtils.toString(f, "UTF-8")
        f.close()
    try:
        print("[tiến độ] Kiểm tra lịch chạy mới nhất của MBTA")
        zpath, etag = download(old)
        if zpath:
            tag = load_zip(spark, zpath)
            print(f"[tiến độ] Lịch chạy mới nhất của MBTA: {tag}")
        if etag and etag != old:
            out = fs.create(etag_path, True)
            out.write(bytearray(etag.encode()))
            out.close()
    except (OSError, urllib.error.URLError) as e:
        print(f"[cảnh báo] Không kiểm tra được lịch mới của MBTA ({e}); dùng bản đã có trong MinIO.")
    ok = sorted(s.getPath().getName() for s in fs.listStatus(jvm.org.apache.hadoop.fs.Path("s3a://gtfs/"))
                if s.getPath().getName().startswith("published=") and have(s.getPath().getName()[len("published="):]))
    print(f"[tiến độ] Lịch chạy dùng cho dữ liệu mới: {ok[-1] if ok else 'CHƯA CÓ'}")


def main():
    spark = SparkSession.builder.getOrCreate()
    if sys.argv[1:] == ["sync"]:
        sync(spark)
    else:  # job hằng ngày của Airflow: tải bản hiện tại của MBTA (Airflow không gắn ổ D)
        zpath, _ = download()
        load_zip(spark, zpath)
    spark.stop()


if __name__ == "__main__":
    main()
