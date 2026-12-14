"""Các DAG của hệ thống theo dõi độ trễ xe buýt MBTA (ghi chú triển khai, mục 6 bước 7).

| DAG                  | Lịch        | Việc |
|----------------------|-------------|------|
| gtfs_daily           | hằng ngày   | nạp phiên bản lịch chạy GTFS mới (job Spark gtfs_load.py; đã có thì bỏ qua) |
| weather_hourly       | hằng giờ    | thời tiết Boston 2 ngày gần nhất từ Open-Meteo -> MinIO weather/hourly/ |
| tu_full_daily        | hằng ngày   | chép bản TripUpdates đầy đủ từ D:\\bus_data lên MinIO raw/trip_updates_full/ |
| history_monthly      | hằng tháng  | thời tiết lịch sử + lịch sử bus MBTA mọi năm từ 2020 (tự nhận năm mới; chỉ tải lại khi MBTA đổi file), rồi chạy phân tích |
| analysis_weekly      | hằng tuần   | phân tích điểm nghẽn, dồn xe, thời tiết (history_analysis.py) -> bảng report_* |

Không bật catchup: mỗi lần chạy tự bù phần bị lỡ (thời tiết lấy 2 ngày gần nhất, chép TripUpdates đồng bộ cả thư mục,
nạp GTFS/lịch sử lấy bản mới nhất), nên khi máy tắt lâu rồi bật lại không sinh hàng loạt lần chạy thừa.
"""
import json
from datetime import date, timedelta

import pendulum
from kubernetes.client import models as k8s
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task

from busdelay_common import DEFAULT_ARGS, mc_task, s3, spark_task

START = pendulum.datetime(2026, 12, 1, tz="UTC")
BOSTON = {"latitude": 42.3601, "longitude": -71.0589}
HOURLY = "temperature_2m,precipitation,snowfall,wind_speed_10m"
COMMON = dict(start_date=START, catchup=False, default_args=DEFAULT_ARGS, tags=["busdelay"], max_active_runs=1)


def save_weather_days(hourly, upto=None):
    """Kết quả hourly của Open-Meteo (giờ Boston) -> mỗi ngày một file JSON lines trong MinIO. Trả về số ngày đã ghi."""
    days = {}
    for i, t in enumerate(hourly["time"]):
        if upto and t > upto:
            break  # giờ chưa tới là số dự báo, không lưu như số đo
        row = {k: hourly[k][i] for k in hourly}
        if row["precipitation"] is None:
            continue
        days.setdefault(t[:10], []).append(row)
    client = s3()
    for d, rows in days.items():
        client.put_object(Bucket="weather", Key=f"hourly/date={d}/data.json",
                          Body="\n".join(json.dumps(r) for r in rows).encode())
    return len(days)


def open_meteo(url, **params):
    import requests
    r = requests.get(url, params={**BOSTON, "hourly": HOURLY, "timezone": "America/New_York", **params}, timeout=120)
    r.raise_for_status()
    return r.json()["hourly"]


@dag(schedule="@daily", description="Nạp phiên bản lịch chạy GTFS mới nhất vào MinIO", **COMMON)
def gtfs_daily():
    spark_task("gtfs_load", "gtfs_load.py")


@dag(schedule="@hourly", description="Thời tiết Boston 2 ngày gần nhất -> MinIO", **COMMON)
def weather_hourly():
    @task
    def fetch():
        now_boston = pendulum.now("America/New_York").strftime("%Y-%m-%dT%H:00")
        return save_weather_days(open_meteo("https://api.open-meteo.com/v1/forecast", past_days=2, forecast_days=1),
                                 upto=now_boston)
    fetch()


@dag(schedule="@daily", description="Chép bản TripUpdates đầy đủ từ D:\\bus_data lên MinIO", **COMMON)
def tu_full_daily():
    mc_task("mirror_tu_full", ["mirror", "--overwrite", "/data/raw/trip_updates_full", "m/raw/trip_updates_full"],
            volumes=[k8s.V1Volume(name="data", host_path=k8s.V1HostPathVolumeSource(path="/mnt/d/bus_data", type="Directory"))],
            volume_mounts=[k8s.V1VolumeMount(name="data", mount_path="/data", read_only=True)])


@dag(schedule="@monthly", description="Thời tiết lịch sử + lịch sử bus MBTA từ 2020, rồi phân tích", **COMMON)
def history_monthly():
    @task
    def weather_backfill():
        # archive-api trễ vài ngày; phần gần đây do weather_hourly lo
        end = (date.today() - timedelta(days=6)).isoformat()
        return save_weather_days(open_meteo("https://archive-api.open-meteo.com/v1/archive",
                                            start_date="2020-01-01", end_date=end))

    # mọi năm MBTA đã đăng (từ 2020) nạp lần lượt trong một job: năm chưa đổi thì bỏ qua, năm mới tự được nạp
    load = spark_task("history_load", "history_load.py", ["all"], executors=2)
    analyze = TriggerDagRunOperator(task_id="run_analysis", trigger_dag_id="analysis_weekly")
    weather_backfill() >> load >> analyze   # nối tiếp để không chạy 2 job Spark cùng lúc (RAM)


@dag(schedule="@weekly", description="Phân tích điểm nghẽn, dồn xe, thời tiết -> bảng report_*", **COMMON)
def analysis_weekly():
    spark_task("history_analysis", "history_analysis.py", executors=2)


gtfs_daily()
weather_hourly()
tu_full_daily()
history_monthly()
analysis_weekly()
