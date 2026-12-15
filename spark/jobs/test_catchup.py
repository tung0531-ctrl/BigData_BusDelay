"""Test phần không cần Spark của catchup.py. Chạy: py spark/jobs/test_catchup.py (Windows hoặc trong pod)."""
import gzip
import os
import tempfile
import unittest

import catchup as c


def write(root, rel, *blocks, tail=b""):
    path = os.path.join(root, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        for b in blocks:
            f.write(gzip.compress(b))
        f.write(tail)
    return os.path.getsize(path)


class CatchupTest(unittest.TestCase):
    def test_pending_starts_after_forwarder_offset_and_skips_done_days(self):
        with tempfile.TemporaryDirectory() as root:
            first = len(gzip.compress(b"a\n"))
            size = write(root, "raw/vehicle_positions/2026-12-14/15.jsonl.gz", b"a\n", b"b\n")
            write(root, "raw/vehicle_positions/2026-12-12/01.jsonl.gz", b"x\n")
            write(root, "raw/trip_updates/2026-12-14/14.jsonl.gz", b"t\n")
            st = {"offsets": {"raw/vehicle_positions/2026-12-14/15.jsonl.gz": first},
                  "done_days": ["vehicle_positions/2026-12-12"]}
            got = c.pending(root, st)
            self.assertEqual([(h, s, a, b) for h, s, _, a, b in got],
                             [("2026-12-14/14", "trip_updates", 0, len(gzip.compress(b"t\n"))),
                              ("2026-12-14/15", "vehicle_positions", first, size)])

    def test_pending_rereads_from_ready_hour_only_when_there_is_new_data(self):
        from datetime import datetime, timezone
        with tempfile.TemporaryDirectory() as root:
            old = write(root, "raw/vehicle_positions/2026-12-14/13.jsonl.gz", b"a\n")
            sent = write(root, "raw/vehicle_positions/2026-12-14/14.jsonl.gz", b"b\n")
            st = {"offsets": {"raw/vehicle_positions/2026-12-14/13.jsonl.gz": old,
                              "raw/vehicle_positions/2026-12-14/14.jsonl.gz": sent}, "done_days": []}
            ready = datetime(2026, 12, 14, 14, 50, tzinfo=timezone.utc)
            self.assertEqual(c.pending(root, st, ready), [])
            new = write(root, "raw/vehicle_positions/2026-12-14/15.jsonl.gz", b"c\n")
            self.assertEqual([(h, a, b) for h, _, _, a, b in c.pending(root, st, ready)],
                             [("2026-12-14/14", 0, sent), ("2026-12-14/15", 0, new)])

    def test_newer_drops_lines_fetched_before_ready(self):
        from datetime import datetime, timezone
        ready = datetime.fromtimestamp(1000, timezone.utc)
        keep = [b'{"fetched_at":880.0,"x":1}', b'{"fetched_at":1200.5,"x":1}', b"dong la"]
        self.assertEqual(c.newer([b'{"fetched_at":879.9,"x":1}'] + keep, ready), keep)

    def test_complete_lines_stops_before_half_written_block(self):
        whole = gzip.compress(b"a\nb\n")
        lines, used = c.complete_lines(whole + gzip.compress(b"c\n")[:5])
        self.assertEqual((lines, used), ([b"a", b"b"], len(whole)))

    def test_chunks_group_at_most_n_hours(self):
        items = [(h, s, "", 0, 1) for h in ["d/01", "d/02", "d/03"] for s in ("tu", "vp")]
        self.assertEqual([[i[0] for i in p] for p in c.chunks(items, hours=2)],
                         [["d/01", "d/01", "d/02", "d/02"], ["d/03", "d/03"]])

    def test_pick_version_latest_published_by_that_day(self):
        tags = ["20261211T223039Z", "20261120T100000Z", "20261218T000000Z"]
        self.assertEqual(c.pick_version(tags, "20261214"), "20261211T223039Z")
        self.assertEqual(c.pick_version(tags, "20261101"), "20261120T100000Z")  # cũ hơn mọi bản: dùng bản cũ nhất

    def test_state_roundtrip(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "offsets.json")
            self.assertEqual(c.load_state(p), {"offsets": {}, "done_days": []})
            c.save_state({"offsets": {"x": 3}, "done_days": []}, p)
            self.assertEqual(c.load_state(p)["offsets"], {"x": 3})

    def test_boston_hour_label(self):
        self.assertEqual(c.boston("2026-12-14/15"), "14/12 10h")


if __name__ == "__main__":
    unittest.main()
