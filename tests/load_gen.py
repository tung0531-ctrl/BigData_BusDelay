"""Bộ phát tải: phát lại bản tin thật (file bộ thu) vào hai topic thử với tốc độ tăng dần, đúng tỷ lệ vị trí xe / giờ dự đoán.
Bản tin đi theo thứ tự thời gian thu, qua đúng hàm to_message của forwarder. Chạy trong cụm, xem tests/load.sh.
Mỗi giây in: GEN <giây epoch> <topic> <partition> <offset cuối Kafka đã xác nhận>. Mỗi bậc in BAC <tốc độ> <bắt đầu> <kết thúc> <số đã gửi>.
"""
import argparse
import heapq
import json
import os
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from collector import complete_lines
from forwarder import to_message

p = argparse.ArgumentParser()
p.add_argument("--bootstrap", default="kafka.busdelay.svc:9092")
p.add_argument("--root", default="/data")
p.add_argument("--day", required=True)
p.add_argument("--hour", type=int, required=True)      # giờ UTC bắt đầu phát lại
p.add_argument("--steps", required=True)               # "500,1000,2000"
p.add_argument("--seconds", type=float, default=90)
p.add_argument("--rest", type=float, default=60)       # nghỉ giữa hai bậc để xử lý hết phần tồn
p.add_argument("--suffix", required=True)
a = p.parse_args()

admin = AdminClient({"bootstrap.servers": a.bootstrap})
TOPIC = {"vehicle_positions": f"lt_vp_{a.suffix}", "trip_updates": f"lt_tu_{a.suffix}"}
for f in admin.create_topics([NewTopic(t, 3, 3, config={"min.insync.replicas": "2"}) for t in TOPIC.values()]).values():
    f.result(30)


def lines(source):
    h = a.hour
    while True:
        path = os.path.join(a.root, "raw", source, a.day, f"{h:02d}.jsonl.gz")
        if not os.path.exists(path):
            return
        with open(path, "rb") as f:
            for x in complete_lines(f.read())[0]:
                yield float(x[14:x.index(b",")]), source, x
        h += 1


stream = heapq.merge(lines("vehicle_positions"), lines("trip_updates"), key=lambda x: x[0])
prod = Producer({"bootstrap.servers": a.bootstrap, "acks": "all", "enable.idempotence": True, "compression.type": "zstd",
                 "linger.ms": 50, "queue.buffering.max.messages": 500000})
last = {}


def done(err, m):
    if err:
        raise RuntimeError(err)
    last[(m.topic(), m.partition())] = m.offset()


print("SAN_SANG", json.dumps(TOPIC), flush=True)
while not os.path.exists("/tmp/go"):                   # chờ job Spark khởi động xong
    time.sleep(1)
for rate in [int(x) for x in a.steps.split(",")]:
    t0, n, tick = time.time(), 0, 0
    while time.time() - t0 < a.seconds:
        try:
            _, source, x = next(stream)
        except StopIteration:
            print("HET_DU_LIEU", flush=True)
            break
        key, value = to_message(x, source)
        prod.produce(TOPIC[source], key=key, value=value, on_delivery=done)
        n += 1
        if n % 50 == 0:
            prod.poll(0)
            if int(time.time()) != tick:
                tick = int(time.time())
                for (t, part), off in sorted(last.items()):
                    print("GEN", tick, t, part, off)
            time.sleep(max(0, t0 + n / rate - time.time()))
    prod.flush(60)
    t1 = time.time()
    for (t, part), off in sorted(last.items()):
        print("GEN", round(t1, 2), t, part, off)
    print("BAC", rate, round(t0, 2), round(t1, 2), n, flush=True)
    time.sleep(a.rest)
print("XONG", flush=True)
