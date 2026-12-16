"""Forwarder: đọc file do bộ thu ghi và gửi vào Kafka. Chạy trong cụm, thư mục bus_data gắn vào /data (chỉ đọc).

Mỗi vài giây quét raw/vehicle_positions và raw/trip_updates, gửi các khối gzip mới ghi xong.
Vị trí đã gửi của từng file lưu ở <state>/offsets.json, nên khởi động lại không gửi lại từ đầu
(có thể trùng vài bản tin nếu pod tắt đúng lúc giữa gửi và lưu; Spark bỏ trùng).
Lần đầu chạy (chưa có offsets.json) sẽ gửi toàn bộ dữ liệu đã thu: đây cũng là cách phát lại.

Bản tin gửi đi dạng JSON kèm khai báo cấu trúc (schema + payload) để Kafka Connect ghi được Parquet
mà không cần Schema Registry. `entity` giữ nguyên bản tin gốc dưới dạng chuỗi JSON.
Timestamp của Kafka là lúc gửi; thời gian sự kiện nằm trong payload (xem ghi chú triển khai, mục 5).
"""
import argparse
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

from collector import complete_lines

log = logging.getLogger("forwarder")

# thư mục trong raw/ -> (topic, hàm lấy khóa, tên trường chứa timestamp sự kiện)
SOURCES = {
    "vehicle_positions": ("vehicle_positions", lambda e: ((e.get("vehicle") or {}).get("vehicle") or {}).get("id"), "vehicle"),
    "trip_updates": ("trip_updates", lambda e: ((e.get("trip_update") or {}).get("trip") or {}).get("trip_id"), "trip_update"),
}
SCHEMA = {"type": "struct", "name": "busdelay.raw", "optional": False, "fields": [
    {"field": "fetched_at", "type": "int64", "optional": False},   # ms, lúc bộ thu tải về
    {"field": "feed_ts", "type": "int64", "optional": True},       # ms, timestamp của cả feed
    {"field": "event_ts", "type": "int64", "optional": True},      # ms, timestamp của riêng bản tin
    {"field": "entity_key", "type": "string", "optional": True},   # mã xe hoặc mã chuyến
    {"field": "entity", "type": "string", "optional": False},      # bản tin gốc (JSON)
]}


def to_message(line, source):
    """Một dòng của file thu -> (khóa, giá trị) gửi Kafka. Lỗi định dạng thì ném ValueError."""
    rec = json.loads(line)
    _, key_of, body_field = SOURCES[source]
    e = rec["entity"]
    key = key_of(e)
    ts = (e.get(body_field) or {}).get("timestamp")
    payload = {
        "fetched_at": int(rec["fetched_at"] * 1000),
        "feed_ts": int(rec["feed_ts"]) * 1000 if rec.get("feed_ts") else None,
        "event_ts": int(ts) * 1000 if ts else None,
        "entity_key": key,
        "entity": json.dumps(e, separators=(",", ":"), ensure_ascii=False),
    }
    value = json.dumps({"schema": SCHEMA, "payload": payload}, separators=(",", ":"), ensure_ascii=False)
    return (key.encode() if key else None), value.encode()


class State:
    """Vị trí đã gửi của từng file + các ngày đã gửi xong (để khỏi quét lại thư mục cũ)."""

    def __init__(self, path):
        self.path = path
        self.offsets, self.done_days = {}, set()
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            self.offsets, self.done_days = d["offsets"], set(d["done_days"])

    def save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"offsets": self.offsets, "done_days": sorted(self.done_days)}, f)
        os.replace(tmp, self.path)


def pending_files(root, state, now):
    """Các file còn phần chưa gửi: (nguồn, đường dẫn tương đối, kích thước). Đánh dấu ngày cũ đã gửi xong."""
    yesterday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
    out = []
    for source in SOURCES:
        base = os.path.join(root, "raw", source)
        if not os.path.isdir(base):
            continue
        for day in sorted(os.listdir(base)):
            tag = f"{source}/{day}"
            if tag in state.done_days:
                continue
            complete = True
            for name in sorted(os.listdir(os.path.join(base, day))):
                rel = f"raw/{source}/{day}/{name}"
                size = os.path.getsize(os.path.join(root, rel))
                if size > state.offsets.get(rel, 0):
                    out.append((source, rel, size))
                    complete = False
            if complete and day < yesterday:  # ngày đã qua hẳn và gửi xong: không quét lại nữa
                state.done_days.add(tag)
                for k in [k for k in state.offsets if k.startswith(f"raw/{tag}/")]:
                    del state.offsets[k]
    return out


def forward_once(root, state, producer, now):
    """Gửi phần mới của mọi file. Trả về số bản tin đã gửi."""
    sent = 0
    for source, rel, size in pending_files(root, state, now):
        start = state.offsets.get(rel, 0)
        with open(os.path.join(root, rel), "rb") as f:
            f.seek(start)
            lines, used = complete_lines(f.read(size - start))
        if not used:
            continue  # khối đang ghi dở, lần sau đọc tiếp
        topic = SOURCES[source][0]
        for line in lines:
            try:
                key, value = to_message(line, source)
                producer.produce(topic, value=value, key=key)
            except (ValueError, KeyError, TypeError):
                producer.produce("dead_letter", value=line, key=rel.encode())
            producer.poll(0)
        if producer.flush(60) != 0:
            raise RuntimeError("Kafka chưa nhận hết bản tin, sẽ gửi lại")
        state.offsets[rel] = start + used  # chỉ lưu vị trí sau khi Kafka đã nhận
        state.save()
        sent += len(lines)
    state.save()
    return sent


def main():
    p = argparse.ArgumentParser(description="Gửi dữ liệu đã thu vào Kafka")
    p.add_argument("--root", default="/data")
    p.add_argument("--state", default="/state/offsets.json")
    p.add_argument("--bootstrap", default="kafka.busdelay.svc:9092")
    p.add_argument("--interval", type=float, default=5)
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    from confluent_kafka import Producer  # chỉ cần khi chạy thật, test không cần
    producer = Producer({"bootstrap.servers": a.bootstrap, "acks": "all", "enable.idempotence": True,
                         "compression.type": "zstd", "linger.ms": 200,
                         "error_cb": lambda err: log.warning("Kafka: %s", err)})
    state = State(a.state)
    log.info("Bắt đầu: %s -> %s", a.root, a.bootstrap)
    while True:
        try:
            n = forward_once(a.root, state, producer, datetime.now(timezone.utc))
            if n:
                log.info("Đã gửi %d bản tin", n)
        except Exception as e:  # Kafka tạm thời không sẵn sàng...: thử lại vòng sau
            log.warning("Lỗi: %r", e)
        time.sleep(a.interval)


if __name__ == "__main__":
    main()
