import gzip
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "collector"))
import collector  # noqa: E402
import forwarder as fw  # noqa: E402


class FakeProducer:
    def __init__(self):
        self.sent, self.fail = [], False

    def produce(self, topic, value, key=None):
        self.sent.append((topic, key, value))

    def poll(self, _):
        pass

    def flush(self, _):
        return 1 if self.fail else 0


def vp(vid, ts):
    return {"id": vid, "vehicle": {"vehicle": {"id": vid}, "trip": {"route_id": "1"}, "timestamp": ts}}


NOW = datetime(1970, 1, 3, tzinfo=timezone.utc)


class TestForwarder(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.state = fw.State(os.path.join(self.root, "offsets.json"))
        self.path = os.path.join(self.root, "raw", "vehicle_positions", "1970-01-01", "00.jsonl.gz")

    def tearDown(self):
        self.tmp.cleanup()

    def test_sends_new_records_once_with_schema(self):
        today = datetime(1970, 1, 1, 1, tzinfo=timezone.utc)  # file đang thuộc ngày hiện tại
        collector.append_records(self.root, "vehicle_positions", [vp("y1", 100), vp("y2", 101)], 99, 1.5)
        p = FakeProducer()
        self.assertEqual(fw.forward_once(self.root, self.state, p, today), 2)
        topic, key, value = p.sent[0]
        msg = json.loads(value)
        self.assertEqual((topic, key), ("vehicle_positions", b"y1"))
        self.assertEqual(msg["payload"]["fetched_at"], 1500)
        self.assertEqual(msg["payload"]["event_ts"], 100000)
        self.assertEqual(json.loads(msg["payload"]["entity"])["id"], "y1")
        self.assertEqual(msg["schema"]["name"], "busdelay.raw")
        # chạy lại: không có gì mới; ghi thêm một khối: chỉ gửi khối đó
        self.assertEqual(fw.forward_once(self.root, self.state, p, today), 0)
        collector.append_records(self.root, "vehicle_positions", [vp("y3", 102)], 99, 2)
        self.assertEqual(fw.forward_once(self.root, self.state, p, today), 1)

    def test_half_written_block_waits(self):
        collector.append_records(self.root, "vehicle_positions", [vp("y1", 100)], 99, 0)
        whole = gzip.compress(b'{"fetched_at":1,"feed_ts":1,"entity":{"id":"y9"}}\n')
        with open(self.path, "ab") as f:
            f.write(whole[:-5])
        p = FakeProducer()
        self.assertEqual(fw.forward_once(self.root, self.state, p, NOW), 1)
        with open(self.path, "ab") as f:
            f.write(whole[-5:])
        self.assertEqual(fw.forward_once(self.root, self.state, p, NOW), 1)

    def test_kafka_failure_keeps_offset_and_bad_lines_go_to_dead_letter(self):
        os.makedirs(os.path.dirname(self.path))
        with open(self.path, "ab") as f:
            f.write(gzip.compress(b'not json\n'))
        p = FakeProducer()
        p.fail = True
        with self.assertRaises(RuntimeError):
            fw.forward_once(self.root, self.state, p, NOW)
        self.assertEqual(self.state.offsets, {})
        p.fail = False
        fw.forward_once(self.root, self.state, p, NOW)
        self.assertEqual(p.sent[-1][0], "dead_letter")

    def test_finished_old_day_is_not_scanned_again(self):
        collector.append_records(self.root, "vehicle_positions", [vp("y1", 100)], 99, 0)
        p = FakeProducer()
        fw.forward_once(self.root, self.state, p, NOW)
        fw.forward_once(self.root, self.state, p, NOW)
        self.assertIn("vehicle_positions/1970-01-01", self.state.done_days)
        self.assertEqual(fw.State(self.state.path).done_days, {"vehicle_positions/1970-01-01"})


if __name__ == "__main__":
    unittest.main()
