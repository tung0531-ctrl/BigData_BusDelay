"""Bộ thu dữ liệu xe buýt MBTA (GTFS Realtime), chỉ dùng thư viện chuẩn Python.

Mỗi ~20 giây tải VehiclePositions và TripUpdates, giữ lại xe buýt, bỏ bản tin trùng,
cắt TripUpdates còn 3 trạm kế tiếp, rồi ghi file gzip theo giờ (UTC):
    <root>/raw/<loại>/<YYYY-MM-DD>/<HH>.jsonl.gz
Mỗi dòng: {"fetched_at": epoch, "feed_ts": epoch, "entity": {...bản tin gốc...}}.
Cứ 5 phút ghi thêm một bản TripUpdates đầy đủ vào raw/trip_updates_full.
Các file này là bản gốc để phát lại vào Kafka sau này.
Mỗi khi MBTA phát hành lịch chạy (GTFS Static) mới, giữ một bản ZIP: <root>/gtfs/published=<thời điểm>.zip,
để luồng tính bù (spark/jobs/catchup.py) dùng đúng lịch của từng ngày đã thu (quyết định 14/12).
"""
import argparse
import csv
import gzip
import io
import json
import logging
import logging.handlers
import os
import re
import shutil
import sys
import threading
import time
import urllib.error
import urllib.request
import zipfile
import zlib
from datetime import datetime, timezone

VP_URL = "https://cdn.mbta.com/realtime/VehiclePositions.json"
TU_URL = "https://cdn.mbta.com/realtime/TripUpdates.json"
GTFS_URL = "https://cdn.mbta.com/MBTA_GTFS.zip"
UA = "bus-delay-collector/1.0"
log = logging.getLogger("collector")


def fetch(url, cache, timeout=60):
    """GET có điều kiện (ETag / Last-Modified). Trả về bytes, hoặc None nếu chưa đổi (304)."""
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip"})
    old = cache.get(url, {})
    if old.get("etag"):
        req.add_header("If-None-Match", old["etag"])
    if old.get("modified"):
        req.add_header("If-Modified-Since", old["modified"])
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read()
            if r.headers.get("Content-Encoding") == "gzip":
                body = gzip.decompress(body)
            cache[url] = {"etag": r.headers.get("ETag"), "modified": r.headers.get("Last-Modified")}
            return body
    except urllib.error.HTTPError as e:
        if e.code == 304:
            return None
        raise


def bus_routes_from_gtfs(zip_bytes):
    """Tập route_id có route_type = 3 (xe buýt) trong GTFS Static."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z, z.open("routes.txt") as f:
        return {r["route_id"] for r in csv.DictReader(io.TextIOWrapper(f, "utf-8-sig")) if r["route_type"] == "3"}


def save_gtfs(root, zip_bytes):
    """Giữ ZIP lịch chạy theo thời điểm phát hành (feed_info.feed_version), trùng thì bỏ qua. Trả về đường dẫn."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
        version = z.read("feed_info.txt").decode("utf-8-sig").splitlines()[1]
    m = re.search(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})", version)
    if not m:
        raise ValueError("không đọc được thời điểm phát hành: " + version)
    d = os.path.join(root, "gtfs")
    os.makedirs(d, exist_ok=True)
    path = os.path.join(d, "published={}{}{}T{}{}{}Z.zip".format(*m.groups()))
    if not os.path.exists(path):
        with open(path + ".tmp", "wb") as f:
            f.write(zip_bytes)
        os.replace(path + ".tmp", path)
    return path


def trim_stops(tu, n=3):
    """Giữ các stop_time_update đến hết trạm thứ n còn giờ dự đoán; các trạm SKIPPED xen giữa vẫn giữ."""
    out, kept = [], 0
    for s in tu.get("stop_time_update", []):
        out.append(s)
        has_time = (s.get("arrival") or {}).get("time") or (s.get("departure") or {}).get("time")
        if has_time and s.get("schedule_relationship") != "SKIPPED":
            kept += 1
            if kept == n:
                break
    return dict(tu, stop_time_update=out)


class Deduper:
    """Bỏ bản tin trùng theo khóa (mã xe hoặc mã chuyến) + timestamp. Quên khóa không thấy quá max_age giây."""

    def __init__(self, max_age=6 * 3600):
        self.seen, self.max_age = {}, max_age

    def is_new(self, key, ts, now):
        if ts is None:
            return True
        if self.seen.get(key, (None,))[0] == ts:
            return False
        self.seen[key] = (ts, now)
        return True

    def prune(self, now):
        self.seen = {k: v for k, v in self.seen.items() if now - v[1] < self.max_age}


def select(feed, kind, routes, dedup, now, trim=True):
    """Lọc các entity xe buýt mới từ một feed. kind: 'vp' hoặc 'tu'."""
    out = []
    for e in feed.get("entity", []):
        body = e.get("vehicle") if kind == "vp" else e.get("trip_update")
        if not body:
            continue
        if routes is not None and (body.get("trip") or {}).get("route_id") not in routes:
            continue
        if kind == "vp":
            key = (body.get("vehicle") or {}).get("id") or e.get("id")
        else:
            key = (body.get("trip") or {}).get("trip_id") or e.get("id")
        if dedup is not None and not dedup.is_new(key, body.get("timestamp"), now):
            continue
        if kind == "tu" and trim:
            e = dict(e, trip_update=trim_stops(body))
        out.append(e)
    return out


def append_records(root, name, entities, feed_ts, now):
    """Ghi thêm một khối gzip vào file theo giờ. Mỗi lần ghi là một gzip member hoàn chỉnh."""
    if not entities:
        return
    t = datetime.fromtimestamp(now, timezone.utc)
    d = os.path.join(root, "raw", name, t.strftime("%Y-%m-%d"))
    os.makedirs(d, exist_ok=True)
    lines = b"".join(
        json.dumps({"fetched_at": round(now, 3), "feed_ts": feed_ts, "entity": e}, separators=(",", ":"),
                   ensure_ascii=False).encode() + b"\n" for e in entities)
    with open(os.path.join(d, t.strftime("%H") + ".jsonl.gz"), "ab") as f:
        f.write(gzip.compress(lines))
        f.flush()
        os.fsync(f.fileno())


def complete_lines(data):
    """Giải nén các khối gzip đã ghi xong. Trả về (các dòng, số byte đã dùng).
    Khối cuối chưa ghi xong (hoặc bị cắt dở khi máy tắt) không được tính."""
    lines, used = [], 0
    while used < len(data):
        d = zlib.decompressobj(31)  # 31 = định dạng gzip
        try:
            chunk = d.decompress(data[used:])
        except zlib.error:
            break
        if not d.eof:
            break
        lines.extend(x for x in chunk.splitlines() if x)
        used = len(data) - len(d.unused_data)
    return lines, used


def read_records(path):
    """Đọc lại một file đã thu. Bỏ qua khối cuối bị cắt dở (máy tắt giữa lúc ghi)."""
    with open(path, "rb") as f:
        lines, _ = complete_lines(f.read())
    return [json.loads(x) for x in lines]


def lock_single_instance(root):
    """Không cho chạy hai bộ thu cùng lúc (ví dụ Task Scheduler và chạy tay)."""
    f = open(os.path.join(root, "collector.lock"), "a+")
    try:
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return None
    return f


def refresh_routes(state, routes_file):
    """Chạy nền: 6 giờ kiểm tra GTFS một lần, chỉ tải lại khi ETag đổi (file ~37 MB, tải có thể mất vài phút
    và giành băng thông với feed chính). ETag lưu xuống đĩa nên khởi động lại không phải tải lại."""
    cache_file = routes_file + ".etag.json"
    cache = {}
    if state["routes"] is not None and os.path.exists(cache_file):  # chỉ dùng ETag cũ khi đã có danh sách tuyến
        with open(cache_file, encoding="utf-8") as f:
            cache = json.load(f)
    gtfs_dir = os.path.join(os.path.dirname(routes_file), "gtfs")
    os.makedirs(gtfs_dir, exist_ok=True)
    while True:
        try:
            z = fetch(GTFS_URL, cache, timeout=900)
            if z is None and not os.listdir(gtfs_dir):  # đã có tuyến nhưng chưa giữ ZIP lịch nào: tải đủ một lần
                cache = {}
                z = fetch(GTFS_URL, cache, timeout=900)
            if z is not None:
                log.info("Đã giữ lịch chạy %s", save_gtfs(os.path.dirname(routes_file), z))
                state["routes"] = bus_routes_from_gtfs(z)
                with open(routes_file, "w", encoding="utf-8") as f:
                    json.dump(sorted(state["routes"]), f)
                with open(cache_file, "w", encoding="utf-8") as f:
                    json.dump(cache, f)
                log.info("Cập nhật danh sách tuyến bus: %d tuyến", len(state["routes"]))
            wait = 6 * 3600
        except Exception as e:  # mạng chập chờn: thử lại sớm, đừng chờ 6 giờ
            log.warning("Không cập nhật được danh sách tuyến, thử lại sau 10 phút: %r", e)
            wait = 600
        time.sleep(wait)


def run(args):
    root = args.root
    os.makedirs(os.path.join(root, "logs"), exist_ok=True)
    handlers = [logging.handlers.RotatingFileHandler(os.path.join(root, "logs", "collector.log"),
                                                     maxBytes=5 << 20, backupCount=3, encoding="utf-8")]
    if sys.stderr:  # pythonw (chạy nền) không có cửa sổ console
        handlers.append(logging.StreamHandler())
    logging.basicConfig(level=logging.INFO, handlers=handlers, format="%(asctime)s %(levelname)s %(message)s")
    lock = lock_single_instance(root)
    if lock is None:
        log.error("Đã có một bộ thu khác đang chạy với %s, thoát.", root)
        return 1

    cache, state = {}, {"routes": None}
    routes_file = os.path.join(root, "bus_routes.json")
    if os.path.exists(routes_file):
        with open(routes_file, encoding="utf-8") as f:
            state["routes"] = set(json.load(f))
    threading.Thread(target=refresh_routes, args=(state, routes_file), daemon=True).start()
    dvp, dtu = Deduper(), Deduper()
    last_full, errors = 0, 0
    stats = {"started": time.time(), "polls": 0, "vp": 0, "tu": 0, "errors": 0}
    log.info("Bắt đầu thu vào %s, chu kỳ %ss", root, args.interval)

    while True:
        tick = time.time()
        try:
            routes = state["routes"]  # None khi chưa có: tạm ghi mọi phương tiện để không mất dữ liệu

            free_gb = shutil.disk_usage(root).free / 2**30
            if free_gb < args.min_free_gb:
                log.error("Ổ chỉ còn %.1f GB (< %s GB), tạm dừng ghi", free_gb, args.min_free_gb)
            else:
                failed = 0
                for url, kind, name in ((VP_URL, "vp", "vehicle_positions"), (TU_URL, "tu", "trip_updates")):
                    try:  # mỗi feed riêng: một feed lỗi không làm mất feed kia
                        body = fetch(url, cache, timeout=args.timeout)
                        if body is None:
                            continue  # feed chưa đổi
                        feed = json.loads(body)
                    except Exception as e:  # mạng treo, feed lỗi: bỏ lượt này, lượt sau thử lại
                        failed += 1
                        stats["errors"] += 1
                        log.warning("Lỗi tải %s: %r", name, e)
                        continue
                    ts = (feed.get("header") or {}).get("timestamp")
                    now = time.time()
                    ents = select(feed, kind, routes, dvp if kind == "vp" else dtu, now)
                    append_records(root, name, ents, ts, now)
                    stats[kind] += len(ents)
                    if kind == "tu" and now - last_full >= args.full_every:
                        append_records(root, "trip_updates_full", select(feed, "tu", routes, None, now, trim=False),
                                       ts, now)
                        last_full = now
                errors = errors + 1 if failed == 2 else 0
            stats["polls"] += 1
        except Exception as e:  # lỗi khác (ghi file...): ghi log rồi thử lại, không dừng hẳn
            errors += 1
            stats["errors"] += 1
            log.warning("Lỗi lần %d: %r", errors, e)

        if stats["polls"] % 30 == 0:
            dvp.prune(tick)
            dtu.prune(tick)
        stats["last_poll"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        with open(os.path.join(root, "status.json"), "w", encoding="utf-8") as f:
            json.dump(stats, f)
        # mạng treo lẻ tẻ thì thử lại ngay lượt sau; chỉ nghỉ lâu khi cả hai feed lỗi liên tiếp từ 3 lượt
        wait = args.interval if errors < 3 else min(300, args.interval * 2 ** min(errors - 2, 4))
        time.sleep(max(1.0, wait - (time.time() - tick)))


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--root", default=r"D:\bus_data", help="thư mục lưu dữ liệu")
    p.add_argument("--interval", type=float, default=20, help="chu kỳ tải (giây)")
    p.add_argument("--full-every", type=float, default=300, help="chu kỳ lưu TripUpdates đầy đủ (giây)")
    p.add_argument("--min-free-gb", type=float, default=5, help="ngừng ghi khi ổ còn ít hơn (GB)")
    p.add_argument("--timeout", type=float, default=15, help="bỏ một lượt tải nếu mạng treo quá (giây)")
    sys.exit(run(p.parse_args()))


if __name__ == "__main__":
    main()
