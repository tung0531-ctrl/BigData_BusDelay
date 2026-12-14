import gzip
import io
import os
import tempfile
import unittest
import zipfile

import collector as c


def stu(seq, t=None, rel=None):
    s = {"stop_sequence": seq, "stop_id": str(seq)}
    if t:
        s["arrival"] = {"time": t}
    if rel:
        s["schedule_relationship"] = rel
    return s


class TestCollector(unittest.TestCase):
    def test_trim_keeps_three_timed_stops_and_skips_between(self):
        tu = {"stop_time_update": [stu(1, rel="SKIPPED"), stu(2, 100), stu(3, rel="SKIPPED"), stu(4, 200),
                                   stu(5, 300), stu(6, 400)]}
        self.assertEqual([s["stop_sequence"] for s in c.trim_stops(tu)["stop_time_update"]], [1, 2, 3, 4, 5])
        self.assertEqual(len(tu["stop_time_update"]), 6)  # bản gốc không bị sửa

    def test_select_filters_bus_and_dedups(self):
        feed = {"entity": [
            {"id": "a", "vehicle": {"vehicle": {"id": "v1"}, "trip": {"route_id": "1"}, "timestamp": 10}},
            {"id": "b", "vehicle": {"vehicle": {"id": "v2"}, "trip": {"route_id": "Red"}, "timestamp": 10}},
        ]}
        d = c.Deduper()
        self.assertEqual([e["id"] for e in c.select(feed, "vp", {"1"}, d, 0)], ["a"])
        self.assertEqual(c.select(feed, "vp", {"1"}, d, 1), [])  # cùng timestamp: trùng
        feed["entity"][0]["vehicle"]["timestamp"] = 30
        self.assertEqual(len(c.select(feed, "vp", {"1"}, d, 2)), 1)

    def test_append_and_read_survive_truncated_tail(self):
        with tempfile.TemporaryDirectory() as root:
            c.append_records(root, "x", [{"id": 1}], 5, 0)
            c.append_records(root, "x", [{"id": 2}, {"id": 3}], 6, 1)
            path = os.path.join(root, "raw", "x", "1970-01-01", "00.jsonl.gz")
            with open(path, "ab") as f:
                f.write(gzip.compress(b'{"id": 4}\n')[:-6])  # mô phỏng máy tắt giữa lúc ghi
            self.assertEqual([r["entity"]["id"] for r in c.read_records(path)], [1, 2, 3])

    def test_bus_routes_from_gtfs(self):
        b = io.BytesIO()
        with zipfile.ZipFile(b, "w") as z:
            z.writestr("routes.txt", "﻿route_id,route_type\n1,3\nRed,1\n66,3\n")
        self.assertEqual(c.bus_routes_from_gtfs(b.getvalue()), {"1", "66"})

    def test_save_gtfs_names_by_publish_time_once(self):
        b = io.BytesIO()
        with zipfile.ZipFile(b, "w") as z:
            z.writestr("feed_info.txt", "\ufefffeed_version\nWinter 2027, 2026-12-10T21:41:25+00:00, version D\n")
        with tempfile.TemporaryDirectory() as root:
            p = c.save_gtfs(root, b.getvalue())
            self.assertEqual(os.path.basename(p), "published=20261210T214125Z.zip")
            self.assertEqual(c.save_gtfs(root, b.getvalue()), p)
            self.assertEqual(os.listdir(os.path.join(root, "gtfs")), ["published=20261210T214125Z.zip"])


if __name__ == "__main__":
    unittest.main()
