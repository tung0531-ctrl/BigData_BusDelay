"""Xuất truy vấn SQL của dashboard thời gian thực thành script pgbench, biến Grafana thay bằng giá trị cố định (xem lại tại một mốc).
Dùng: python3 tests/dash_queries.py <epoch mốc xem> <file ra>. Một giao dịch pgbench = một lượt làm mới toàn bộ dashboard.
"""
import json
import re
import sys
import time

at, out = sys.argv[1], sys.argv[2]
d = json.load(open("infra/grafana/dashboards/realtime.json", encoding="utf-8"))
sub = {"play": at, "speed": "1", "t_start": str(int(time.time()) + 10**6), "ghim": "''", "route": "'__all'", "vehicle": "'__all'", "status": "'__all'"}
qs = []


def walk(ps):
    for p in ps:
        for t in p.get("targets", []):
            if t.get("rawSql"):
                qs.append((p["id"], t["rawSql"]))
        walk(p.get("panels", []))


walk(d["panels"])
with open(out, "w", encoding="utf-8", newline="\n") as f:
    for pid, q in qs:
        q = re.sub(r"--[^\n]*", " ", q)
        q = re.sub(r"\$\{(\w+)(?::\w+)?\}|\$(\w+)", lambda m: sub.get(m[1] or m[2], m[0]), q)
        left = re.findall(r"\$\{?\w+", q)
        assert not left, f"panel {pid}: chưa thay {left}"
        f.write(re.sub(r"\s+", " ", q).strip().rstrip(";") + ";\n")
print(len(qs), "truy vấn")
