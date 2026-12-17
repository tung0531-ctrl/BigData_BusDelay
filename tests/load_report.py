"""Phân tích một lần chạy tests/load.sh: thông lượng, lag, độ trễ p50/p95/max của từng bậc tải.
Độ trễ của một bản tin = lúc lô chứa nó ghi xong vào database - lúc Kafka xác nhận bản tin (sai số ~1 giây).
Theo kịp = thời gian xử lý lô (p95) không quá chu kỳ 20 giây VÀ lúc hết bậc tải, phần tồn ít hơn 1,5 chu kỳ tải (30 giây).
Dùng: python3 tests/load_report.py <thư mục>/<tên>     (đọc <tên>.gen.log, <tên>.spark.log, <tên>.top.log)
"""
import bisect
import collections
import json
import sys
from datetime import datetime

base = sys.argv[1]
TRIGGER = 20
gen, steps = collections.defaultdict(list), []      # (topic, partition) -> [(giây, offset cuối)]
for x in open(base + ".gen.log", encoding="utf-8"):
    w = x.split()
    if w and w[0] == "GEN":
        gen[(w[2], int(w[3]))].append((float(w[1]), int(w[4])))
    elif w and w[0] == "BAC":
        steps.append((int(w[1]), float(w[2]), float(w[3]), int(w[4])))


def acked_at(tp, off):
    """Lúc Kafka xác nhận bản tin ở vị trí off."""
    g = gen[tp]
    i = bisect.bisect_left([o for _, o in g], off)
    return g[min(i, len(g) - 1)][0]


def offsets(o):
    if not o:
        return {}
    o = json.loads(o) if isinstance(o, str) else o
    return {(t, int(p)): v for t, ps in o.items() for p, v in ps.items()}


queries = collections.defaultdict(list)     # tên -> [(lúc bắt đầu, lúc xong, số dòng, {(topic,partition): (từ, tới)})]
for x in open(base + ".spark.log", encoding="utf-8"):
    if not x.startswith("PROGRESS "):
        continue
    p = json.loads(x[9:])
    t0 = datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00")).timestamp()
    rng = {}
    for s in p["sources"]:
        a, b = offsets(s.get("startOffset")), offsets(s.get("endOffset"))
        for tp in b:
            rng[tp] = (a.get(tp, 0), b[tp])
    queries[p["name"]].append((t0, t0 + p["durationMs"].get("triggerExecution", 0) / 1000, p["numInputRows"], rng))


def pct(xs, q):     # xs: [(giá trị, trọng số)]
    xs = sorted(xs)
    tot, acc = sum(w for _, w in xs), 0
    for v, w in xs:
        acc += w
        if acc >= q * tot:
            return v
    return float("nan")


out = []
for rate, a, b, n in steps:
    row = {"tai": rate, "thuc_te": round(n / (b - a)), "ban_tin": n}
    for q in ("positions", "passages", "delays"):
        lat, dur, done = [], [], 0.0
        for t0, t1, rows, rng in queries[q]:
            for tp, (lo, hi) in rng.items():
                step = max(1, (hi - lo) // 20)
                for off in range(lo, hi, step):
                    t = acked_at(tp, off)
                    if a <= t <= b:
                        lat.append((t1 - t, min(step, hi - off)))
                        done = max(done, t1)
            if rows and a <= t0 <= b + TRIGGER:
                dur.append((t1 - t0, 1))
        # lag lúc hết bậc tải: bản tin đã vào Kafka mà chưa nằm trong lô nào ghi xong trước đó
        lag = 0
        for tp, g in gen.items():
            topics = {t for _, _, _, r in queries[q] for t in r}
            if tp not in topics:
                continue
            end = max((o for t, o in g if t <= b), default=0)
            got = max((r[tp][1] for _, t1, _, r in queries[q] if t1 <= b and tp in r), default=0)
            lag += max(0, end + 1 - got)
        row[q] = {"p50": round(pct(lat, .5), 1), "p95": round(pct(lat, .95), 1), "max": round(max((v for v, _ in lat), default=0), 1),
                  "lo_p95_s": round(pct(dur, .95), 1), "ton_cuoi": lag, "het_ton_s": round(done - b, 1)}
    row["theo_kip"] = all(row[q]["lo_p95_s"] <= TRIGGER and row[q]["ton_cuoi"] <= 1.5 * TRIGGER * rate for q in ("positions", "passages", "delays"))
    out.append(row)
    print(json.dumps(row, ensure_ascii=False))
ram = collections.defaultdict(float)
for x in open(base + ".top.log"):
    w = x.split()
    if len(w) >= 4:
        k = "kafka" if "kafka" in w[1] else "db" if "timescale" in w[1] else "spark"
        ram[(w[0], k)] += float(w[3].rstrip("Mi"))
print("RAM lớn nhất (MiB):", {k: round(max(v for (_, kk), v in ram.items() if kk == k)) for k in {kk for _, kk in ram}})
