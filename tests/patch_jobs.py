"""Tạo bản sao của job thật để thử tải: cùng logic, chỉ đổi nơi đọc/ghi (topic thử, database loadtest, checkpoint riêng).
Dùng: LOAD_RUN=<tên> LOAD_CAP=<bản tin/lô/topic> LOAD_DAY=<yyyy-mm-dd> python3 tests/patch_jobs.py <thư mục ra>. Chuỗi cần thay không còn trong job thì báo lỗi, không chạy nhầm vào dữ liệu thật.
"""
import os
import pathlib
import sys

out = pathlib.Path(sys.argv[1])
RUN, CAP, DAY = (os.environ.get(k, d) for k, d in (("LOAD_RUN", "x"), ("LOAD_CAP", "20000"), ("LOAD_DAY", "2026-12-16")))
jobs = pathlib.Path(__file__).parent.parent / "spark" / "jobs"


def patch(name, new_name, pairs):
    s = (jobs / name).read_text(encoding="utf-8")
    for old, new in pairs:
        assert old in s, f"{name}: không thấy {old!r}"
        s = s.replace(old, new)
    (out / new_name).write_text(s, encoding="utf-8")


DB = (':5432/busdelay"', ':5432/loadtest"')
LISTENER = '''spark = SparkSession.builder.getOrCreate()
from pyspark.sql.streaming import StreamingQueryListener


class _Log(StreamingQueryListener):
    def onQueryStarted(self, event): pass
    def onQueryIdle(self, event): pass
    def onQueryTerminated(self, event): pass
    def onQueryProgress(self, event): print("PROGRESS " + " ".join(event.progress.json.split()), flush=True)


spark.streams.addListener(_Log())
'''
patch("stream_delay.py", "load_stream.py", [
    DB,
    ('"s3a://checkpoints/stream_delay"', f'"s3a://checkpoints/loadtest/{RUN}"'),
    ("spark = SparkSession.builder.getOrCreate()\n", LISTENER),
    ('read("vehicle_positions")', f'read("lt_vp_{RUN}")'),
    ('read("trip_updates")', f'read("lt_tu_{RUN}")'),
    ('.option("maxOffsetsPerTrigger", 20000)', f'.option("maxOffsetsPerTrigger", {CAP})'),
    ("dates = L.service_dates()", f'dates = L.service_dates(datetime.fromisoformat("{DAY}T15:00:00+00:00"))'),
])
patch("history_analysis.py", "load_history.py", [
    DB,
    ("import os\n", "import os\nimport sys\nimport time\n_t0 = time.time()\n"),
    ('h = spark.read.parquet("s3a://history/bus_arrival/")',
     'h = spark.read.parquet("s3a://history/bus_arrival/").where(F.col("year").between(int(sys.argv[1]), int(sys.argv[2])))'),
    ("spark.stop()", 'print(f"BENCH_BATCH nam={sys.argv[1]}-{sys.argv[2]} executor={os.environ[\'SPARK_EXECUTORS\']} '
                     'dong={sched.count()} giay={time.time() - _t0:.0f}")\nspark.stop()'),
])
