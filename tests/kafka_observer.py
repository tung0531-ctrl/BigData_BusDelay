"""Quan sát Kafka trong lúc gây lỗi: gửi đều bản tin có số thứ tự, ghi lại mọi lần Kafka xác nhận, cuối buổi đọc lại toàn bộ.
Bản tin đã được xác nhận mà đọc lại không thấy = mất dữ liệu. Mỗi giây ghi số broker và số bản sao đang đồng bộ (ISR).
Chạy trong cụm, xem tests/fault.sh. Dòng cuối "KETQUA {...}" là kết quả.
"""
import argparse
import json
import threading
import time
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

p = argparse.ArgumentParser()
p.add_argument("--bootstrap", default="kafka.busdelay.svc:9092")
p.add_argument("--topic", required=True)
p.add_argument("--seconds", type=float, default=120)
p.add_argument("--rate", type=float, default=100)
a = p.parse_args()

conf = {"bootstrap.servers": a.bootstrap}
admin = AdminClient(conf)
for f in admin.create_topics([NewTopic(a.topic, 3, 3, config={"min.insync.replicas": "2"})]).values():
    f.result(30)
time.sleep(3)

t0 = time.time()
acks, errors, stop = {}, [], threading.Event()   # seq -> (lúc gửi, lúc xác nhận)
isr_log = []


def watch():
    """Mỗi giây: (giây, số broker, ISR nhỏ nhất trong các partition)."""
    adm = AdminClient({**conf, "topic.metadata.refresh.interval.ms": 1000})
    while not stop.is_set():
        try:
            md = adm.list_topics(a.topic, timeout=3)
            isr = min(len(x.isrs) for x in md.topics[a.topic].partitions.values())
            state = (len(md.brokers), isr)
        except Exception:  # noqa: BLE001  không hỏi được cụm: ghi -1
            state = (-1, -1)
        if not isr_log or isr_log[-1][1:] != state:
            isr_log.append((round(time.time() - t0, 1), *state))
            print("ISR", isr_log[-1], flush=True)
        stop.wait(1)


threading.Thread(target=watch, daemon=True).start()
prod = Producer({**conf, "acks": "all", "enable.idempotence": True, "linger.ms": 20, "compression.type": "zstd"})


def cb(seq, sent):
    def done(err, _msg):
        if err:
            errors.append((seq, str(err)))
        else:
            acks[seq] = (sent, time.time())
    return done


n = 0
while time.time() - t0 < a.seconds:
    prod.produce(a.topic, key=str(n % 500), value=str(n), on_delivery=cb(n, time.time()))
    n += 1
    prod.poll(0)
    time.sleep(max(0, t0 + n / a.rate - time.time()))
left = prod.flush(120)
stop.set()

cons = Consumer({**conf, "group.id": str(uuid.uuid4()), "auto.offset.reset": "earliest", "enable.auto.commit": False})
parts = [TopicPartition(a.topic, i, 0) for i in range(3)]
ends = {i: cons.get_watermark_offsets(TopicPartition(a.topic, i), timeout=30)[1] for i in range(3)}
cons.assign(parts)
seen, total = set(), 0
while total < sum(ends.values()):
    m = cons.poll(30)
    if m is None:
        break
    if m.error():
        continue
    seen.add(int(m.value()))
    total += 1

at = sorted(x[1] for x in acks.values())
gap, gap_at = max(((y - x, x - t0) for x, y in zip(at, at[1:])), default=(0, 0))
lat = sorted(y - x for x, y in acks.values())
q = lambda f: round(lat[int(f * (len(lat) - 1))] * 1000, 1)  # noqa: E731
print("KETQUA", json.dumps({
    "gui": n, "xac_nhan": len(acks), "loi": len(errors), "chua_ro": left, "doc_lai": total,
    "mat": len(set(acks) - seen), "trung": total - len(seen), "gian_doan_dai_nhat_s": round(gap, 2), "luc_s": round(gap_at, 1),
    "ack_ms_p50": q(.5), "ack_ms_p95": q(.95), "ack_ms_max": q(1), "isr": isr_log}, ensure_ascii=False), flush=True)
for f in admin.delete_topics([a.topic]).values():
    f.result(30)
