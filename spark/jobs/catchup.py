"""Luồng tính bù (quyết định 14/12): xử lý dữ liệu bộ thu đã ghi trên ổ D trong lúc stream tắt. Chạy trước mỗi lần bật
stream (bus.ps1 stream on) hoặc riêng (bus.ps1 catchup).

- Phần cần tính = phần file trong D:\\bus_data\\raw (gắn vào /busdata) mà forwarder CHƯA gửi Kafka, theo vị trí trong
  /state/offsets.json (ổ forwarder-state). Stream phải đang tắt: forwarder dùng chung file vị trí này và cả hai cùng
  ghi các bảng tạm stg_*.
- Chia theo giờ dữ liệu, mỗi phần tối đa CHUNK_HOURS giờ: giải nén các khối gzip đã ghi xong ra đĩa tạm rồi Spark
  (chạy local trong pod) tính giống stream (delay_logic): vị trí xe, lượt qua trạm + độ trễ thực tế, dự đoán trạm kế
  tiếp, độ trễ theo tuyến từng phút; lịch chạy = phiên bản có hiệu lực cho các ngày đó (bộ thu giữ ZIP mỗi bản mới,
  gtfs_load.py sync nạp vào MinIO); rồi đánh giá cảnh báo theo từng phút và công bố mốc dữ liệu đã đủ (advance_ready).
- Xong mỗi phần thì lưu vị trí mới vào offsets.json: dừng giữa chừng thì lần sau chạy tiếp; bật stream thì forwarder
  chỉ gửi phần thu sau đó. Ghi bằng upsert nên tính lại một phần không sinh dòng trùng.
- In tiến độ "[tiến độ] ..." kèm thời gian còn lại ước lượng; bus.sh hiện các dòng này ra màn hình.
"""
import json
import os
import shutil
import tempfile
import time
import zlib
from datetime import datetime, timedelta, timezone

ROOT, STATE = "/busdata", "/state/offsets.json"
SOURCES = {"vehicle_positions": "vehicle", "trip_updates": "trip_update"}  # nguồn -> trường chứa timestamp bản tin
CHUNK_HOURS = 3  # 6 giờ ban ngày làm pod 3 GiB hết RAM (đo 15/12)
JDBC = "jdbc:postgresql://timescaledb.busdelay.svc:5432/busdelay"
USER = "busdelay"


def complete_lines(data):
    """Giống collector.complete_lines: giải nén các khối gzip đã ghi xong -> (các dòng, số byte đã dùng)."""
    lines, used = [], 0
    while used < len(data):
        d = zlib.decompressobj(31)
        try:
            chunk = d.decompress(data[used:])
        except zlib.error:
            break
        if not d.eof:
            break
        lines.extend(x for x in chunk.splitlines() if x)
        used = len(data) - len(d.unused_data)
    return lines, used


def load_state(path=STATE):
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    return {"offsets": {}, "done_days": []}


def save_state(st, path=STATE):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f)
    os.replace(tmp, path)


def pending(root, st, since=None):
    """Phần cần tính: [(giờ 'YYYY-MM-DD/HH' UTC, nguồn, đường dẫn tương đối, từ byte, tới byte)], theo thời gian: phần chưa gửi
    Kafka, cộng phần đã gửi từ giờ của `since` (mốc dữ liệu đã đủ): có thể stream đã nhận nhưng chưa xử lý xong lúc bị tắt.
    Không có gì mới chưa gửi thì trả về rỗng."""
    out, done, fresh = [], set(st["done_days"]), False
    again = since.strftime("%Y-%m-%d/%H") if since else "9999"
    for source in SOURCES:
        base = os.path.join(root, "raw", source)
        if not os.path.isdir(base):
            continue
        for day in sorted(os.listdir(base)):
            if f"{source}/{day}" in done and day < again[:10]:
                continue
            for name in sorted(os.listdir(os.path.join(base, day))):
                rel, hour = f"raw/{source}/{day}/{name}", f"{day}/{name[:2]}"
                size = os.path.getsize(os.path.join(root, rel))
                start = size if f"{source}/{day}" in done else st["offsets"].get(rel, 0)
                fresh = fresh or size > start
                if hour >= again:
                    start = 0
                if size > start:
                    out.append((hour, source, rel, start, size))
    return sorted(out) if fresh else []


def newer(lines, since):
    """Bỏ các dòng tải trước `since` 2 phút (file giờ đó đọc lại từ đầu). Dòng bắt đầu bằng {"fetched_at":<giây>,"""
    if since is None:
        return lines
    cut, mark = since.timestamp() - 120, b'{"fetched_at":'

    def old(x):
        end = x.find(b",")
        try:
            return x.startswith(mark) and float(x[len(mark):end]) < cut
        except ValueError:
            return False   # dòng lạ: giữ lại, parse_raw sẽ xử lý
    return [x for x in lines if not old(x)]


def chunks(items, hours=CHUNK_HOURS):
    """Gom theo giờ dữ liệu, mỗi phần tối đa `hours` giờ khác nhau."""
    out, keys = [], []
    for it in items:
        if not keys or (it[0] != keys[-1] and len(keys) == hours):
            out.append([])
            keys = []
        if not keys or it[0] != keys[-1]:
            keys.append(it[0])
        out[-1].append(it)
    return out


def pick_version(tags, service_date):
    """Phiên bản lịch cho ngày khai thác yyyyMMdd: bản mới nhất phát hành không sau ngày đó; không có thì bản cũ nhất.
    shortcut: một phiên bản cho cả phần (≤ 3 giờ), đủ vì MBTA vài tuần mới đổi lịch; cần chính xác hơn thì chọn theo ngày."""
    ok = [t for t in sorted(tags) if t[:8] <= service_date]
    return ok[-1] if ok else sorted(tags)[0]


def boston(hour_key):
    """'2026-12-14/15' (UTC) -> '14/12 10h' giờ Boston."""
    t = datetime.strptime(hour_key, "%Y-%m-%d/%H").replace(tzinfo=timezone.utc)
    try:
        from zoneinfo import ZoneInfo
        t = t.astimezone(ZoneInfo("America/New_York"))
    except Exception:  # noqa: BLE001  máy không có dữ liệu múi giờ: lệch 1 giờ vào mùa hè cũng chỉ ảnh hưởng dòng in
        t = t - timedelta(hours=5)
    return t.strftime("%d/%m %Hh")


def duration(sec):
    sec = int(sec)
    return f"{sec // 3600} giờ {sec % 3600 // 60} phút" if sec >= 3600 else f"{sec // 60} phút {sec % 60} giây"


def main():
    from pyspark.sql import SparkSession, functions as F

    import delay_logic as L

    password = os.environ["PGPASSWORD"]
    props = {"user": USER, "password": password, "driver": "org.postgresql.Driver"}
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions", "4")

    def execute(sql):
        conn = spark._jvm.java.sql.DriverManager.getConnection(JDBC, USER, password)
        try:
            conn.createStatement().execute(sql)
        finally:
            conn.close()

    def upsert(df, table, cols, key=None, update=False, sql=None):
        c = ", ".join(cols)
        if sql is None:
            act = ("DO UPDATE SET " + ", ".join(f"{x} = EXCLUDED.{x}" for x in cols if x not in key)) if update else "DO NOTHING"
            sql = f"INSERT INTO {table} ({c}) SELECT {c} FROM stg_{table} ON CONFLICT ({', '.join(key)}) {act}"
        df.select(*cols).write.mode("overwrite").option("truncate", "true").jdbc(JDBC, f"stg_{table}", properties=props)
        execute(sql)

    ready = (spark.read.jdbc(JDBC, "(SELECT ready_ts FROM stream_progress) x", properties=props).first() or [None])[0]
    ready = ready.replace(tzinfo=timezone.utc) if ready else None   # phiên Spark dùng UTC
    st = load_state()
    items = pending(ROOT, st, ready)
    if not items:
        print("[tiến độ] Không có dữ liệu cần tính bù: mọi dữ liệu bộ thu đã được xử lý.")
        print("[xong]")
        return
    parts = chunks(items)
    total = sum(b - a for *_, a, b in items)
    hours = sorted({it[0] for it in items})
    print(f"[tiến độ] Cần tính bù {len(hours)} giờ dữ liệu ({boston(hours[0])} → {boston(hours[-1])} giờ Boston), "
          f"{total / 1e6:.0f} MB nén, chia {len(parts)} phần")

    jvm = spark._jvm
    root = jvm.org.apache.hadoop.fs.Path("s3a://gtfs/")
    fs = root.getFileSystem(spark._jsc.hadoopConfiguration())
    tags = [s.getPath().getName()[len("published="):] for s in fs.listStatus(root)
            if s.getPath().getName().startswith("published=")
            and fs.exists(jvm.org.apache.hadoop.fs.Path(s.getPath().toString() + "/_SUCCESS_ALL"))]
    if not tags:
        raise RuntimeError("Chưa có lịch chạy GTFS trong MinIO: chạy gtfs_load.py sync trước")

    t0, done = time.time(), 0
    for i, part in enumerate(parts, 1):
        tmp = tempfile.mkdtemp(dir="/tmp")
        new_off, n_lines = {}, 0
        for _, source, rel, a, b in part:
            with open(os.path.join(ROOT, rel), "rb") as f:
                f.seek(a)
                lines, used = complete_lines(f.read(b - a))
            lines = newer(lines, ready)
            if lines:
                os.makedirs(os.path.join(tmp, source), exist_ok=True)
                with open(os.path.join(tmp, source, rel.replace("/", "_") + ".jsonl"), "wb") as f:
                    f.write(b"\n".join(lines) + b"\n")
            n_lines += len(lines)
            new_off[rel] = a + used

        def raw(source):
            d = os.path.join(tmp, source)
            return L.parse_raw(spark.read.text("file://" + d), SOURCES[source]) if os.path.isdir(d) else None

        vp, tu = raw("vehicle_positions"), raw("trip_updates")
        pos = L.positions(vp).dropDuplicates(["vehicle_id", "ts"]).cache() if vp is not None else None
        span = pos.agg(F.min("ts"), F.max("ts")).first() if pos is not None else None
        if span and span[0]:
            dates = sorted(r[0] for r in pos.select("start_date").distinct().collect() if r[0])
            upsert(pos, "vehicle_position", L.POS_COLS, ["vehicle_id", "ts"])
        if span and span[0] and dates:
            gtfs = f"s3a://gtfs/published={pick_version(tags, dates[-1])}"
            stop_times = L.active_stop_times(spark, gtfs, dates).cache()
            upsert(L.stop_passages(pos, stop_times), "stop_passage", L.PASS_COLS, sql=L.PASS_SQL)
            if tu is not None:
                delays = L.current_trips(L.trip_delays(tu, stop_times), pos).dropDuplicates(["trip_id", "ts"]).cache()
                upsert(delays, "delay_event", L.DELAY_COLS, ["trip_id", "ts"])
                upsert(L.route_minute(delays), "route_delay_1m", L.ROUTE_COLS, ["route_id", "bucket"], update=True)
                delays.unpersist()
            # trạm cuối các chuyến của những ngày này: cảnh báo đứng yên/mất tín hiệu cần (stream ghi lại khi khởi động)
            (stop_times.groupBy("trip_id").agg(F.max(F.col("stop_sequence").cast("int")).alias("last_stop_sequence"),
                                               F.max_by("sched_stop_id", F.col("stop_sequence").cast("int")).alias("stop_id"),
                                               F.max_by("arrival_sec", F.col("stop_sequence").cast("int")).cast("int").alias("arrival_sec"))
             .write.mode("overwrite").option("truncate", "true").jdbc(JDBC, "trip_last_stop", properties=props))
            execute("SELECT remember_terminals()")
            # đánh giá bù cảnh báo, ảnh chụp từ mốc trước tới đây rồi công bố mốc mới
            # (trừ 30 giây: có xe gửi vị trí chậm, nằm ở lần tải sau)
            execute(f"SELECT advance_ready(least('{span[1].isoformat()}+00'::timestamptz, now()) - INTERVAL '30 seconds')")
            stop_times.unpersist()
        if pos is not None:
            pos.unpersist()
        st["offsets"].update(new_off)
        save_state(st)
        shutil.rmtree(tmp, ignore_errors=True)

        done += sum(b - a for *_, a, b in part)
        el = time.time() - t0
        left = el / done * (total - done)
        print(f"[tiến độ] Phần {i}/{len(parts)} xong (tới {boston(part[-1][0])} giờ Boston, {n_lines} bản tin) — "
              f"{done / total:.0%}, đã chạy {duration(el)}, còn khoảng {duration(left)}")
    print(f"[xong] Đã tính bù {len(hours)} giờ dữ liệu trong {duration(time.time() - t0)}.")
    spark.stop()


if __name__ == "__main__":
    main()
