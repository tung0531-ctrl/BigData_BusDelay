"""Nạp dữ liệu lịch sử giờ đến/đi của xe buýt MBTA (một năm) vào MinIO. Job Spark batch; Airflow chạy hằng tháng.
Dùng: history_load.py all | <năm> [<năm> ...]
  all = mọi năm MBTA đã đăng trên ArcGIS từ 2020 (tìm theo tên "MBTA Bus Arrival Departure Times <năm>"), nên năm mới
  tự được nạp khi MBTA đăng (quyết định 14/12: nạp đủ 2020–2026). Các năm nạp lần lượt trong một job (đỡ RAM).

- Bỏ qua nếu file trên ArcGIS chưa đổi so với lần nạp trước (so trường 'modified' của item).
- Giữ ZIP gốc: s3a://history/zip/year=<năm>.zip ; CSV giải nén chỉ nằm tạm trong s3a://history/_staging/ rồi xóa.
- Parquet: s3a://history/bus_arrival/year=<năm>/month=<tháng>/
  Thêm cột: sched_sec, actual_sec (giây trong ngày), delay_sec = thực tế - lịch (giây).
  Giờ trong file có dạng 1900-01-01THH:MM:SSZ, tức chỉ có giờ trong ngày. Giả định đó là giờ địa phương Boston
  (chữ Z không đúng nghĩa UTC) — cần kiểm chứng; phân tích theo giờ trong ngày phụ thuộc giả định này.
"""
import json
import os
import re
import shutil
import sys
import tempfile
import urllib.request

from pyspark.sql import SparkSession, functions as F

API = "https://www.arcgis.com/sharing/rest/content/items/"
SEARCH = ("https://www.arcgis.com/sharing/rest/search?num=100&f=json&q="
          "%22MBTA%20Bus%20Arrival%20Departure%20Times%22%20owner:MBTAHUB_ADMIN")
UA = {"User-Agent": "bus-delay-history/1.0"}
FIRST_YEAR = 2020


def get_json(url):
    return json.load(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60))


def find_items():
    """{năm: mã item ArcGIS} cho mọi năm đã đăng."""
    items = {}
    for r in get_json(SEARCH)["results"]:
        m = re.fullmatch(r"MBTA Bus Arrival Departure Times (\d{4})", r["title"].strip())
        if m and int(m.group(1)) >= FIRST_YEAR:
            items[int(m.group(1))] = r["id"]
    return items


def tod_sec(col):
    """'1900-01-01T19:08:00Z' / '1900-01-01 19:08:00.000' -> 68880 (giây trong ngày); 'NA', 'NULL' -> null."""
    t = F.substring(col, 12, 8)
    return (F.substring(t, 1, 2).try_cast("int") * 3600 + F.substring(t, 4, 2).try_cast("int") * 60
            + F.substring(t, 7, 2).try_cast("int"))


# Tên cột khác nhau giữa các năm, thậm chí giữa các file trong cùng năm (2020: "service_date"/"ServiceDate",
# "direction"/"Direction", "Route", "Stop", "Timepoint"...). So khớp sau khi bỏ "_" và viết thường.
COLUMNS = {"servicedate": "service_date", "routeid": "route_id", "route": "route_id", "directionid": "direction_id",
           "direction": "direction_id", "halftripid": "half_trip_id", "stopid": "stop_id", "stop": "stop_id",
           "timepointid": "time_point_id", "timepoint": "time_point_id", "timepointorder": "time_point_order",
           "pointtype": "point_type", "standardtype": "standard_type", "scheduled": "scheduled", "actual": "actual",
           "scheduledheadway": "scheduled_headway", "headway": "headway"}
NEEDED = sorted(set(COLUMNS.values()))


def normalize(df, name):
    """Đổi tên cột về một bộ chung; thiếu cột thì dừng và báo rõ file nào."""
    df = df.toDF(*[COLUMNS.get(c.strip().lstrip("\ufeff").replace("_", "").lower(), c) for c in df.columns])
    missing = [c for c in NEEDED if c not in df.columns]
    if missing:
        raise SystemExit(f"{name}: thiếu cột {missing}; có {df.columns}")
    return df.select(*NEEDED)


def parse_date(df):
    """Ngày có thể kèm giờ ("2020-10-01 00:00:00.000") hoặc dính ký tự BOM ở đầu dòng (file 2020 nối nhiều file):
    bỏ BOM, lấy 10 ký tự đầu; không đọc được (vd dòng tiêu đề lặp lại giữa file) thì để trống."""
    return df.withColumn("service_date", F.substring(F.regexp_replace("service_date", "\ufeff", ""), 1, 10).try_cast("date"))


def transform(df):
    sched, actual = tod_sec(F.col("scheduled")), tod_sec(F.col("actual"))
    raw = actual - sched
    # chuyến qua nửa đêm: lệch hơn nửa ngày thì cộng/trừ một ngày
    delay = F.when(raw > 43200, raw - 86400).when(raw < -43200, raw + 86400).otherwise(raw)
    return df.select(
        "service_date", "route_id", "direction_id", "half_trip_id",
        "stop_id", "time_point_id", F.col("time_point_order").try_cast("int").alias("time_point_order"), "point_type",
        "standard_type", sched.alias("sched_sec"), actual.alias("actual_sec"), delay.cast("int").alias("delay_sec"),
        F.col("scheduled_headway").try_cast("int").alias("scheduled_headway"),
        F.col("headway").try_cast("int").alias("headway"),
    ).withColumn("month", F.month("service_date"))


def load_year(spark, year, item):
    jvm = spark._jvm
    P = jvm.org.apache.hadoop.fs.Path
    fs = P("s3a://history/").getFileSystem(spark._jsc.hadoopConfiguration())
    meta = get_json(f"{API}{item}?f=json")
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
    with urllib.request.urlopen(urllib.request.Request(f"{API}{item}/data", headers=UA), timeout=900) as r, \
            open(zpath, "wb") as f:
        shutil.copyfileobj(r, f, 1 << 20)
    print(f"Năm {year}: đã tải {os.path.getsize(zpath) >> 20} MB")
    fs.copyFromLocalFile(False, True, P("file://" + zpath), P(f"s3a://history/zip/year={year}.zip"))

    staging = f"s3a://history/_staging/{year}"
    # Giải nén bằng commons-compress (có sẵn trong Spark): ZIP năm 2020 dùng Deflate64, zipfile của Python không đọc được
    z = jvm.org.apache.commons.compress.archivers.zip.ZipFile(jvm.java.io.File(zpath))
    try:
        entries = z.getEntries()
        while entries.hasMoreElements():
            e = entries.nextElement()
            name = os.path.basename(e.getName())
            if e.isDirectory() or not name.lower().endswith(".csv"):
                continue
            local = os.path.join(tmp, name)  # từng file một, đẩy lên rồi xóa ngay để đĩa tạm không đầy
            src, dst = z.getInputStream(e), jvm.java.io.FileOutputStream(local)
            jvm.org.apache.commons.io.IOUtils.copyLarge(src, dst)
            src.close()
            dst.close()
            fs.copyFromLocalFile(True, True, P("file://" + local), P(f"{staging}/{name}"))
    finally:
        z.close()
    os.remove(zpath)

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    parts = []
    for st in fs.listStatus(P(staging)):  # từng file riêng: tiêu đề cột mỗi file có thể khác nhau
        path = st.getPath().toString()
        parts.append(normalize(spark.read.option("header", True).csv(path), path))
    df = parts[0]
    for x in parts[1:]:
        df = df.unionByName(x)
    df = parse_date(df)
    dropped = df.where(F.col("service_date").isNull()).count()
    print(f"Năm {year}: bỏ {dropped} dòng không đọc được ngày")
    df = transform(df.where(F.col("service_date").isNotNull()))
    df.write.mode("overwrite").partitionBy("month").parquet(f"s3a://history/bus_arrival/year={year}")
    out = spark.read.parquet(f"s3a://history/bus_arrival/year={year}")
    print(f"Năm {year}: {out.count()} dòng, {out.select('month').distinct().count()} tháng")
    # định dạng file các năm có thể khác nhau: đếm dòng không đọc được ngày/giờ để phát hiện sớm
    bad = out.where(F.col("service_date").isNull() | (F.col("sched_sec").isNull() & F.col("actual_sec").isNull())).count()
    print(f"Năm {year}: {bad} dòng thiếu ngày hoặc giờ")
    fs.delete(P(staging), True)
    s = fs.create(P(marker), True)
    s.write(bytearray(json.dumps({"modified": meta["modified"]}).encode()))
    s.close()
    shutil.rmtree(tmp, ignore_errors=True)


def main(args):
    items = find_items()
    years = sorted(items) if args == ["all"] else [int(a) for a in args]
    missing = [y for y in years if y not in items]
    if missing:
        raise SystemExit(f"Không tìm thấy trên ArcGIS: {missing}; có: {sorted(items)}")
    print(f"Các năm sẽ kiểm tra: {years}")
    spark = SparkSession.builder.getOrCreate()
    for y in years:
        load_year(spark, y, items[y])
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:] or ["all"])
