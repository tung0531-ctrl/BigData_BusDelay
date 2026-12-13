"""Phần dùng chung cho các DAG: chạy job Spark (driver là pod riêng, như spark/submit.sh) và ghi file vào MinIO."""
from datetime import timedelta

from kubernetes.client import models as k8s
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

NS = "busdelay"
SPARK_IMAGE = "spark:4.3.0-scala2.13-java17-python3-ubuntu"
MC_IMAGE = "cgr.dev/chainguard/minio-client@sha256:968e5d0384070b670a1042207aed7f86eece5fb9e0f7cb5cfa81c9decb6b60e3"
MINIO = "http://minio.busdelay.svc:9000"
DEFAULT_ARGS = {"owner": "busdelay", "retries": 2, "retry_delay": timedelta(minutes=5)}


def _secret(name, secret, key):
    return k8s.V1EnvVar(name=name, value_from=k8s.V1EnvVarSource(
        secret_key_ref=k8s.V1SecretKeySelector(name=secret, key=key)))


def _field(name, path):
    return k8s.V1EnvVar(name=name, value_from=k8s.V1EnvVarSource(field_ref=k8s.V1ObjectFieldSelector(field_path=path)))


def spark_task(task_id, app, args=(), executors=1, **kw):
    """Chạy spark/jobs/<app> trên cụm: pod driver (client mode) tự tạo pod executor. Code lấy từ ConfigMap spark-apps."""
    return KubernetesPodOperator(
        task_id=task_id, namespace=NS, name=f"spark-{task_id.replace('_', '-')}", image=SPARK_IMAGE,
        service_account_name="spark", cmds=["sh", "/apps/run.sh", f"/apps/{app}"], arguments=list(args),
        labels={"app": "spark-batch"},
        env_vars=[
            k8s.V1EnvVar(name="SPARK_IMAGE", value=SPARK_IMAGE), k8s.V1EnvVar(name="SPARK_EXECUTORS", value=str(executors)),
            k8s.V1EnvVar(name="PYTHONUNBUFFERED", value="1"),
            _field("POD_IP", "status.podIP"), _field("POD_NAME", "metadata.name"),
            _secret("AWS_ACCESS_KEY_ID", "minio-root", "MINIO_ROOT_USER"),
            _secret("AWS_SECRET_ACCESS_KEY", "minio-root", "MINIO_ROOT_PASSWORD"),
            _secret("PGPASSWORD", "timescaledb", "BUSDELAY_DB_PASSWORD"),
        ],
        volumes=[k8s.V1Volume(name="apps", config_map=k8s.V1ConfigMapVolumeSource(name="spark-apps")),
                 k8s.V1Volume(name="ivy", persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(claim_name="spark-ivy"))],
        volume_mounts=[k8s.V1VolumeMount(name="apps", mount_path="/apps"), k8s.V1VolumeMount(name="ivy", mount_path="/ivy")],
        container_resources=k8s.V1ResourceRequirements(requests={"cpu": "250m", "memory": "1Gi"}, limits={"memory": "1536Mi"}),
        startup_timeout_seconds=900, get_logs=True, on_finish_action="delete_pod", **kw)


def mc_task(task_id, args, volumes=(), volume_mounts=(), **kw):
    """Chạy một lệnh mc (MinIO client) trong pod riêng; alias "m" trỏ tới MinIO trong cụm."""
    return KubernetesPodOperator(
        task_id=task_id, namespace=NS, name=f"mc-{task_id.replace('_', '-')}", image=MC_IMAGE,
        arguments=["--config-dir", "/tmp/mc", *args],
        env_vars=[_secret("MINIO_ROOT_USER", "minio-root", "MINIO_ROOT_USER"),
                  _secret("MINIO_ROOT_PASSWORD", "minio-root", "MINIO_ROOT_PASSWORD"),
                  k8s.V1EnvVar(name="MC_HOST_m", value=f"http://$(MINIO_ROOT_USER):$(MINIO_ROOT_PASSWORD)@minio.busdelay.svc:9000")],
        volumes=list(volumes), volume_mounts=list(volume_mounts),
        get_logs=True, on_finish_action="delete_pod", **kw)


def s3():
    """boto3 tới MinIO, dùng tài khoản trong biến môi trường (Helm chart gắn vào mọi pod Airflow)."""
    import os
    import boto3
    return boto3.client("s3", endpoint_url=MINIO, aws_access_key_id=os.environ["MINIO_ROOT_USER"],
                        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"], region_name="us-east-1")
